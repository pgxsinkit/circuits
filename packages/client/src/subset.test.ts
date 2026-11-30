// Unit tests for subset LSN positioning — the no-double-count invariant and the merge decision
// table. Pure (no stack): drives `mergeFeedDelta` directly. See
// `docs/ARCHITECTURE.md` §7 (subset queries and client positioning).
// Plus subscription lifecycle (one-shot close, feed cleanup on error) against a fake tRPC.

import { describe, expect, it, vi } from "bun:test";

import type { Row, Schema, StreamEnvelope } from "@circuits/protocol";

import {
  cmpCodePoints,
  createSubset,
  deleteShapeWithRetry,
  lsnToU64,
  makeCmp,
  mergeFeedDelta,
  pageIncludes,
  pageSupersedes,
  parsePageSnapshot,
  startLeaseRenewal,
  type SubsetDeps,
  type SubsetView,
  trackPageSnapshot,
  xid32,
} from "./subset.js";

const fakeFeed = vi.hoisted(() => ({ queue: [] as StreamEnvelope[], wake: undefined as (() => void) | undefined }));

// Drive the collection's actual tail for page/live races; lifecycle tests leave it empty.
await vi.mock("@durable-streams/client", () => ({
  stream: async ({ signal }: { signal: AbortSignal }) => ({
    jsonStream: async function* () {
      while (!signal.aborted) {
        if (fakeFeed.queue.length === 0) {
          await new Promise<void>((resolve) => {
            const wake = () => {
              signal.removeEventListener("abort", wake);
              resolve();
            };
            fakeFeed.wake = wake;
            signal.addEventListener("abort", wake, { once: true });
          });
        }
        if (signal.aborted) break;
        const env = fakeFeed.queue.shift();
        if (env) yield env;
      }
    },
  }),
}));

type Env = Parameters<typeof mergeFeedDelta>[1];

function upsert(id: number, lsn: string | undefined, extra: Record<string, unknown> = {}): Env {
  return {
    type: "issues",
    key: String(id),
    value: { id, ...extra } as Row,
    headers: { operation: "upsert", ...(lsn ? { lsn } : {}) },
  };
}
function del(id: number, lsn: string | undefined): Env {
  return { type: "issues", key: String(id), headers: { operation: "delete", ...(lsn ? { lsn } : {}) } };
}

/** A fresh view seeded with a page read at `snapshotLsn`, window = everything (inView always true). */
function viewSeededWith(pageIds: number[], snapshotLsn: bigint, inView: (r: Row) => boolean = () => true): SubsetView {
  const present = new Set<string>();
  const applied = new Map<string, bigint>();
  for (const id of pageIds) {
    present.add(String(id));
    applied.set(String(id), snapshotLsn);
  }
  return { snapshotLsn, present, applied, inView };
}

describe("lsnToU64", () => {
  it("mirrors the engine pg::lsn_to_u64 ((hi<<32)|lo, hex)", () => {
    expect(lsnToU64("0/0")).toBe(0n);
    expect(lsnToU64("0/2A")).toBe(42n);
    expect(lsnToU64("1/0")).toBe(1n << 32n);
    expect(lsnToU64("0/FF")).toBe(255n);
    expect(lsnToU64("16/0")).toBe(0x16n << 32n);
    expect(lsnToU64(undefined)).toBeNull();
    expect(lsnToU64("")).toBeNull();
  });

  it("returns null (never throws) on a malformed LSN — a throw would kill the feed tail", () => {
    expect(lsnToU64("garbage")).toBeNull(); // no slash
    expect(lsnToU64("zz/zz")).toBeNull(); // non-hex halves
    expect(lsnToU64("0/")).toBeNull(); // empty lo
    expect(lsnToU64("/0")).toBeNull(); // empty hi
    // and mergeFeedDelta treats such deltas as fresh (the null-LSN library-mode path)
    const view = viewSeededWith([1], lsnToU64("0/100")!);
    expect(mergeFeedDelta(view, upsert(1, "not-an-lsn", { t: "x" }))).toEqual({
      type: "update",
      value: { id: 1, t: "x" },
    });
  });
});

describe("mergeFeedDelta — LSN positioning", () => {
  const S = lsnToU64("0/100")!; // snapshot at LSN 0x100

  it("drops an overlap delta already reflected in the page (commit LSN < snapshot) — no double-count", () => {
    const view = viewSeededWith([1], S);
    // A delta for the page row that committed BEFORE the snapshot is already in the page → drop.
    expect(mergeFeedDelta(view, upsert(1, "0/80"))).toBeNull();
    // A genuine live update AFTER the snapshot is applied as an update (not a second insert).
    expect(mergeFeedDelta(view, upsert(1, "0/120", { title: "new" }))).toEqual({
      type: "update",
      value: { id: 1, title: "new" },
    });
  });

  it("never re-inserts a row already in the page; only inserts when absent (no double-count under churn)", () => {
    // A single feed is strictly monotonic in commit LSN (one tailer, commit-ordered table stream), so
    // the realistic sequence is non-decreasing. The invariant: no insert is ever emitted for a pk that
    // is currently present (that would double-count the page row); inserts happen only when absent.
    const view = viewSeededWith([1], S);
    const seq: Env[] = [
      upsert(1, "0/90"), // overlap (< snapshot) → already in page → drop
      upsert(1, "0/110"), // live update
      del(1, "0/130"), // leaves
      upsert(1, "0/140"), // genuinely re-created after the delete → one insert
    ];
    const wasPresent: boolean[] = [];
    const actions = seq.map((e) => {
      wasPresent.push(view.present.has(e.key));
      return mergeFeedDelta(view, e);
    });
    // No insert was emitted while the key was already present.
    actions.forEach((a, i) => {
      if (a && a.type === "insert") expect(wasPresent[i]).toBe(false);
    });
    expect(actions).toEqual([
      null,
      { type: "update", value: { id: 1 } },
      { type: "delete", key: "1" },
      { type: "insert", value: { id: 1 } },
    ]);
  });

  it("does not admit a pre-snapshot row that was outside the first page (floor = snapshot)", () => {
    const view = viewSeededWith([1], S);
    // id=2 not in page; a delta from before the snapshot belongs to a later page (loadMore), not live.
    expect(mergeFeedDelta(view, upsert(2, "0/80"))).toBeNull();
    expect(view.present.has("2")).toBe(false);
    // A move-in after the snapshot is admitted exactly once.
    expect(mergeFeedDelta(view, upsert(2, "0/140"))).toEqual({ type: "insert", value: { id: 2 } });
    expect(mergeFeedDelta(view, upsert(2, "0/150"))).toEqual({ type: "update", value: { id: 2 } });
  });

  it("drops a stale delete older than the row watermark (loadMore-vs-feed race)", () => {
    const L2 = lsnToU64("0/200")!;
    const view = viewSeededWith([1], S);
    view.applied.set("1", L2); // row was refreshed by a loadMore page at 0x200
    expect(mergeFeedDelta(view, del(1, "0/180"))).toBeNull(); // stale delete → drop, row stays
    expect(view.present.has("1")).toBe(true);
    expect(mergeFeedDelta(view, del(1, "0/210"))).toEqual({ type: "delete", key: "1" }); // newer → applied
    expect(view.present.has("1")).toBe(false);
  });

  it("emits a move-out delete when an in-view row updates out of the window", () => {
    let cutoff = 1000;
    const view = viewSeededWith([1], S, (r) => Number(r.id) <= cutoff);
    // id=1 stays in view on a normal update
    expect(mergeFeedDelta(view, upsert(1, "0/110"))).toEqual({ type: "update", value: { id: 1 } });
    // now shrink the window; an update that places id=1 outside → move-out delete
    cutoff = 0;
    expect(mergeFeedDelta(view, upsert(1, "0/120", { id: 1 }))).toEqual({ type: "delete", key: "1" });
    expect(view.present.has("1")).toBe(false);
  });

  it("keeps a tombstone watermark on delete so a stale in-flight loadMore page cannot resurrect the row", () => {
    const view = viewSeededWith([1], S);
    const D = lsnToU64("0/150")!;
    expect(mergeFeedDelta(view, del(1, "0/150"))).toEqual({ type: "delete", key: "1" });
    expect(view.present.has("1")).toBe(false);
    // The watermark survives as a tombstone: absent + watermark w = "deleted at ≥ w".
    expect(view.applied.get("1")).toBe(D);
    // The loadMore guard (`pageSupersedes`) then drops a page snapshotted before the delete…
    const stalePageLsn = lsnToU64("0/120")!;
    const w = view.applied.get("1")!;
    expect(pageSupersedes(stalePageLsn, w, undefined)).toBe(false); // row stays deleted
    // …while a page at/after the delete (row genuinely re-created) is admitted.
    const freshPageLsn = lsnToU64("0/160")!;
    expect(pageSupersedes(freshPageLsn, w, undefined)).toBe(true);
  });

  it("records a tombstone for a delete of a never-seen pk (no write, but no ghost from a stale page)", () => {
    const view = viewSeededWith([1], S);
    // pk 2 was never loaded: the delete emits nothing, but the watermark is recorded so an in-flight
    // older page (pageLsn < 0x150) cannot insert the row the feed already saw deleted.
    expect(mergeFeedDelta(view, del(2, "0/150"))).toBeNull();
    expect(view.present.has("2")).toBe(false);
    expect(view.applied.get("2")).toBe(lsnToU64("0/150")!);
    // A pre-snapshot delete for an unseen pk is not fresh → still dropped with no tombstone.
    expect(mergeFeedDelta(view, del(3, "0/80"))).toBeNull();
    expect(view.applied.has("3")).toBe(false);
  });

  it("keeps a tombstone watermark on a move-out delete too", () => {
    const view = viewSeededWith([1], S, () => false); // window rejects everything
    expect(mergeFeedDelta(view, upsert(1, "0/120"))).toEqual({ type: "delete", key: "1" });
    expect(view.present.has("1")).toBe(false);
    expect(view.applied.get("1")).toBe(lsnToU64("0/120")!);
  });

  it("library mode (no LSN on deltas) falls back to idempotent-by-pk apply", () => {
    const view = viewSeededWith([1], 0n);
    expect(mergeFeedDelta(view, upsert(1, undefined, { t: "x" }))).toEqual({
      type: "update",
      value: { id: 1, t: "x" },
    });
    expect(mergeFeedDelta(view, upsert(2, undefined))).toEqual({ type: "insert", value: { id: 2 } });
    expect(mergeFeedDelta(view, del(2, undefined))).toEqual({ type: "delete", key: "2" });
  });
});

function txn(env: Env, txid: string): Env {
  return { ...env, headers: { ...env.headers, txid } };
}

/**
 * A view seeded from a page whose snapshot is `snapshot` (`xmin:xmax:xip`), read at LSN 0/100 with
 * insert horizon 0/180 — the fields a newer engine returns with every page.
 */
function viewWithSnapshot(pageIds: number[], snapshot: string): SubsetView {
  const snap = parsePageSnapshot("0/100", snapshot, "0/180")!;
  const view: SubsetView = {
    snapshotLsn: snap.lsn,
    snapshot: snap,
    present: new Set(pageIds.map(String)),
    applied: new Map(pageIds.map((id) => [String(id), snap])),
    appliedTxid: new Map(),
    inView: () => true,
  };
  return view;
}

describe("page snapshot positioning (transaction visibility, not LSN order)", () => {
  // T (xid 105) committed at 0/90 — BELOW the page LSN 0/100 — but was still invisible when the
  // page snapshot was taken (a commit is flushed and decoded before it becomes visible), so it is in
  // the snapshot's xip and missing from the page.
  const S = "100:110:105";

  it("applies an insert whose commit LSN is below the page LSN when its transaction was not visible", () => {
    const view = viewWithSnapshot([], S);
    expect(mergeFeedDelta(view, txn(upsert(1, "0/90"), "105"))).toEqual({ type: "insert", value: { id: 1 } });
  });

  it("applies an update to a loaded row when its transaction was not visible to the page", () => {
    const view = viewWithSnapshot([1], S);
    expect(mergeFeedDelta(view, txn(upsert(1, "0/90", { n: 10 }), "105"))).toEqual({
      type: "update",
      value: { id: 1, n: 10 },
    });
    // …and its version is now that change, so a re-delivery of an older change stays dropped.
    expect(view.applied.get("1")).toBe(lsnToU64("0/90")!);
    expect(mergeFeedDelta(view, txn(upsert(1, "0/80", { n: 5 }), "104"))).toBeNull();
  });

  it("drops a change the page already reflects, whatever its LSN relative to the page LSN", () => {
    const view = viewWithSnapshot([1], S);
    // xid 104 was visible (in [xmin, xmax), not in xip) although it committed at 0/120 >= 0/100.
    expect(mergeFeedDelta(view, txn(upsert(1, "0/120"), "104"))).toBeNull();
    expect(mergeFeedDelta(view, txn(upsert(2, "0/120"), "104"))).toBeNull();
    // started after the snapshot
    expect(mergeFeedDelta(view, txn(upsert(1, "0/120", { n: 1 }), "110"))).toEqual({
      type: "update",
      value: { id: 1, n: 1 },
    });
  });

  it("never treats a change at or past the horizon as already in the page, and stops consulting it", () => {
    const view = viewWithSnapshot([1], S);
    expect(pageIncludes(view.snapshot!, lsnToU64("0/17F"), "99")).toBe(true);
    expect(pageIncludes(view.snapshot!, lsnToU64("0/180"), "99")).toBe(false);
    expect(mergeFeedDelta(view, txn(upsert(3, "0/180"), "99"))).toEqual({ type: "insert", value: { id: 3 } });
    expect(view.snapshot!.passed).toBe(true);
  });

  it("compares xids modulo 2^32 across an epoch boundary (xid8 values are masked like the envelope txid)", () => {
    // xmin 2^32-6, xmax 2^32+4, in progress 2^32+3.
    const snap = parsePageSnapshot("0/100", "4294967290:4294967300:4294967299", "0/180")!;
    expect(pageIncludes(snap, lsnToU64("0/90"), "4294967294")).toBe(true);
    expect(pageIncludes(snap, lsnToU64("0/90"), "2")).toBe(true); // 2^32+2
    expect(pageIncludes(snap, lsnToU64("0/90"), "3")).toBe(false); // in progress
    expect(pageIncludes(snap, lsnToU64("0/90"), "5")).toBe(false); // after the snapshot, not "before xmin"
  });

  it("falls back to LSN positioning for an engine without snapshot fields, and for a change without a txid", () => {
    expect(parsePageSnapshot("0/100", undefined, undefined)).toBeNull();
    expect(parsePageSnapshot("0/100", "1:2:", "garbage")).toBeNull();
    const snap = parsePageSnapshot("0/100", S, "0/180")!;
    expect(pageIncludes(snap, lsnToU64("0/90"), undefined)).toBe(true);
    expect(pageIncludes(snap, lsnToU64("0/110"), undefined)).toBe(false);
  });

  it("lets a loadMore page replace a live change only if the page includes that change", () => {
    const view = viewWithSnapshot([], S);
    mergeFeedDelta(view, txn(upsert(1, "0/90", { n: 10 }), "105"));
    const w = view.applied.get("1")!;
    const txid = view.appliedTxid!.get("1");
    // A page whose snapshot still had 105 in progress is older than the view's row.
    expect(pageSupersedes(parsePageSnapshot("0/200", "100:120:105", "0/210")!, w, txid)).toBe(false);
    // One that saw 105 committed may replace it.
    expect(pageSupersedes(parsePageSnapshot("0/200", "106:120:", "0/210")!, w, txid)).toBe(true);
  });
});

describe("xid parsing and per-change bookkeeping", () => {
  it("parses decimal xids modulo 2^32 without regex or BigInt, exactly as the masked xid8 compare did", () => {
    expect(xid32("0")).toBe(0);
    expect(xid32("105")).toBe(105);
    expect(xid32("4294967295")).toBe(4294967295);
    expect(xid32("4294967296")).toBe(0);
    expect(xid32("4294967300")).toBe(4);
    // xid8 values of any epoch, up to the 20-digit maximum, reduce like `BigInt(text) & 0xffffffffn`.
    for (const text of ["123456789012345", "1234567890123456", "98765432109876543", "18446744073709551615"]) {
      expect(xid32(text)).toBe(Number(BigInt(text) & 0xffffffffn));
    }
    for (const bad of ["", " 1", "1 ", "+1", "-1", "1e3", "0x10", "12a"]) expect(xid32(bad)).toBeNull();
  });

  it("records a live change's transaction as a number", () => {
    const view = viewWithSnapshot([], "100:110:105");
    mergeFeedDelta(view, txn(upsert(1, "0/190"), "4294967401"));
    expect(view.appliedTxid!.get("1")).toBe(105);
    mergeFeedDelta(view, upsert(1, "0/1A0"));
    expect(view.appliedTxid!.has("1"), "a change without a txid leaves none behind").toBe(false);
  });

  it("marks a loadMore page snapshot passed, and drops its xip, once the tail reaches its horizon", () => {
    const view = viewWithSnapshot([1], "100:110:105");
    view.pending = [];
    // A loadMore page read later, with its own snapshot and a later horizon.
    const later = parsePageSnapshot("0/200", "106:120:107,108,109", "0/280")!;
    view.applied.set("2", later);
    view.present.add("2");
    trackPageSnapshot(view, later);
    // Below the loadMore horizon: consulted (107 was in progress for that page, so it applies).
    expect(mergeFeedDelta(view, txn(upsert(2, "0/220", { n: 1 }), "107"))).toEqual({
      type: "update",
      value: { id: 2, n: 1 },
    });
    expect(later.passed).toBeUndefined();
    expect(view.snapshot!.passed, "the first page was passed on the way").toBe(true);
    // At its horizon: retired for good.
    mergeFeedDelta(view, txn(upsert(9, "0/280"), "130"));
    expect(later.passed).toBe(true);
    expect(later.xip.size).toBe(0);
    expect(view.pending).toEqual([]);
  });
});

// --- subscription lifecycle (fake tRPC; the durable-streams client is mocked to an empty tail) ---

const testSchema: Schema = {
  tables: { issues: { columns: { id: { type: "int" }, title: { type: "text" } }, primaryKey: "id" } },
};

function fakeDeps(opts: { queryError?: Error } = {}) {
  const deleted: string[] = [];
  const trpc = {
    subset: {
      live: {
        // The HEAD probe against this unroutable URL fails fast and falls back to the origin offset.
        mutate: async () => ({
          shapeId: "feed-1",
          streamPath: "streams/feed-1",
          streamUrl: "http://127.0.0.1:9/streams/feed-1",
        }),
      },
      query: {
        query: async () => {
          if (opts.queryError) throw opts.queryError;
          return { rows: [], lsn: "0/100" };
        },
      },
    },
    shapes: {
      delete: {
        mutate: async ({ id }: { id: string }) => {
          deleted.push(id);
          return { ok: true as const };
        },
      },
    },
  };
  const deps: SubsetDeps = {
    trpc: trpc as unknown as SubsetDeps["trpc"],
    schema: testSchema,
    resolveStreamUrl: (h) => h.streamUrl,
  };
  return { deps, deleted };
}

describe("createSubset lifecycle", () => {
  it("close() deletes the server-side feed exactly once (double/concurrent close is a no-op)", async () => {
    const { deps, deleted } = fakeDeps();
    const sub = await createSubset(deps, { table: "issues" });
    await Promise.all([sub.close(), sub.close()]); // concurrent double-close
    await sub.close(); // and a late third
    expect(deleted).toEqual(["feed-1"]); // exactly one refcount decrement
  });

  it("deletes the feed before rethrowing when the page query-back fails (no feed leak)", async () => {
    const { deps, deleted } = fakeDeps({ queryError: new Error("boom") });
    await expect(createSubset(deps, { table: "issues" })).rejects.toThrow("boom");
    expect(deleted).toEqual(["feed-1"]);
  });
});

describe("loadMore", () => {
  it("retained updates replay in commit order and cannot overwrite a newer accepted page row", async () => {
    let first = true;
    let answer: ((page: unknown) => void) | undefined;
    const trpc = {
      subset: {
        live: {
          mutate: async () => ({
            shapeId: "feed-order",
            streamPath: "streams/feed-order",
            streamUrl: "http://127.0.0.1:9/streams/feed-order",
          }),
        },
        query: {
          query: async () => {
            if (first) {
              first = false;
              return { rows: [{ id: 1, title: "first" }], lsn: "0/1", snapshot: "100:100:", horizon: "0/2" };
            }
            return new Promise((resolve) => {
              answer = resolve;
            });
          },
        },
      },
      shapes: { delete: { mutate: async () => ({ ok: true }) } },
    };
    const sub = await createSubset(
      { trpc: trpc as unknown as SubsetDeps["trpc"], schema: testSchema, resolveStreamUrl: (h) => h.streamUrl },
      { table: "issues", limit: 1 },
    );
    try {
      const loading = sub.loadMore(2);
      await vi.waitFor(() => expect(answer).toBeDefined());
      // Map insertion order is A,B; the newest A@10 must not make B@6 appear
      // newer than a page that already contains a later B@7.
      for (const [id, title, lsn, txid] of [
        [2, "A5", "0/5", "101"],
        [3, "B6", "0/6", "102"],
        [2, "A10", "0/A", "104"],
      ] as const) {
        fakeFeed.queue.push({
          type: "public.issues",
          key: String(id),
          value: { id, title },
          headers: { operation: "upsert", lsn, txid },
        });
      }
      fakeFeed.wake?.();
      await vi.waitFor(() => expect(fakeFeed.queue).toHaveLength(0));
      answer!({
        rows: [
          { id: 2, title: "A5" },
          { id: 3, title: "B7" },
        ],
        lsn: "0/7",
        snapshot: "104:104:",
        horizon: "0/8",
      });
      await loading;
      expect(
        (sub.collection.toArray as unknown as Row[]).filter((r) => r.id !== 1).map(({ id, title }) => ({ id, title })),
      ).toEqual([
        { id: 2, title: "A10" },
        { id: 3, title: "B7" },
      ]);
    } finally {
      await sub.close();
    }
  });

  it("retains an unseen live upsert while a stale page expands the loaded window", async () => {
    let first = true;
    let answer: ((page: unknown) => void) | undefined;
    const fences = { lsn: "0/100", snapshot: "100:110:105", horizon: "0/200" };
    const trpc = {
      subset: {
        live: {
          mutate: async () => ({
            shapeId: "feed-race",
            streamPath: "streams/feed-race",
            streamUrl: "http://127.0.0.1:9/streams/feed-race",
          }),
        },
        query: {
          query: async () => {
            if (first) {
              first = false;
              return { rows: [{ id: 1, title: "first" }], ...fences };
            }
            return new Promise((resolve) => {
              answer = resolve;
            });
          },
        },
      },
      shapes: { delete: { mutate: async () => ({ ok: true }) } },
    };
    const deps: SubsetDeps = {
      trpc: trpc as unknown as SubsetDeps["trpc"],
      schema: testSchema,
      resolveStreamUrl: (h) => h.streamUrl,
    };
    const sub = await createSubset(deps, { table: "issues", limit: 1 });
    try {
      const pending = sub.loadMore(2);
      await vi.waitFor(() => expect(answer).toBeDefined());
      fakeFeed.queue.push({
        type: "public.issues",
        key: "3",
        value: { id: 3, title: "live" },
        headers: { operation: "upsert", lsn: "0/F0", txid: "105" },
      });
      fakeFeed.wake?.();
      await vi.waitFor(() => expect(fakeFeed.queue).toHaveLength(0));
      // id3 is outside the current boundary. Its commit record predates the page LSN,
      // but xid105 is invisible to that snapshot, so the page image remains stale.
      answer!({
        rows: [
          { id: 2, title: "second" },
          { id: 3, title: "stale" },
        ],
        ...fences,
      });
      await pending;
      expect((sub.collection.toArray as unknown as Row[]).find((r) => r.id === 3)?.title).toBe("live");
    } finally {
      await sub.close();
    }
  });

  it("overlapping calls whose responses return in reverse order never regress a row to the older page", async () => {
    // Rows 1..4. Row 3 reads 'old' in a snapshot taken before transaction 101 and 'new' in one after.
    type State = { snapshot: string; title3: string };
    const before: State = { snapshot: "101:101:", title3: "old" };
    const after: State = { snapshot: "102:102:", title3: "new" };
    const page = (st: State, past: number, limit: number) => ({
      rows: [1, 2, 3, 4]
        .filter((id) => id > past)
        .slice(0, limit)
        .map((id) => ({ id, title: id === 3 ? st.title3 : `t${id}` })),
      lsn: "0/100",
      snapshot: st.snapshot,
      horizon: "0/200",
    });
    // Every loadMore request is held until the test answers it with a snapshot of its choosing.
    const requests: Array<{ past: number; answered: boolean; answer: (st: State) => void }> = [];
    let first = true;
    const trpc = {
      subset: {
        live: {
          mutate: async () => ({
            shapeId: "feed-1",
            streamPath: "streams/feed-1",
            streamUrl: "http://127.0.0.1:9/streams/feed-1",
          }),
        },
        query: {
          query: (input: { where?: { col?: string; op?: string; value?: unknown }; limit: number }) => {
            if (first) {
              first = false;
              return Promise.resolve(page(before, 0, input.limit));
            }
            const past = Number(input.where?.value); // the keyset cursor: `id > boundary`
            return new Promise((resolve) => {
              const request = {
                past,
                answered: false,
                answer: (st: State) => ((request.answered = true), resolve(page(st, past, input.limit))),
              };
              requests.push(request);
            });
          },
        },
      },
      shapes: { delete: { mutate: async () => ({ ok: true as const }) } },
    };
    const deps: SubsetDeps = {
      trpc: trpc as unknown as SubsetDeps["trpc"],
      schema: testSchema,
      resolveStreamUrl: (h) => h.streamUrl,
    };
    const sub = await createSubset(deps, { table: "issues", limit: 2 });
    const flush = async () => {
      for (let i = 0; i < 10; i++) await new Promise((r) => setTimeout(r, 0));
    };
    const title3 = () => (sub.collection.toArray as unknown as Row[]).find((r) => Number(r.id) === 3)?.title;
    const shown: unknown[] = [];

    const a = sub.loadMore();
    const b = sub.loadMore();
    await flush();
    // Reversed: every request after the first is answered (newest first) from the later snapshot,
    // before the first is answered from the earlier one; anything issued after that sees the later.
    for (let i = requests.length - 1; i >= 1; i--) {
      requests[i]!.answer(after);
      await flush();
      shown.push(title3());
    }
    requests[0]!.answer(before);
    await flush();
    shown.push(title3());
    for (let i = 1; i < requests.length; i++) {
      if (requests[i]!.answered) continue;
      requests[i]!.answer(after);
      await flush();
      shown.push(title3());
    }
    await Promise.all([a, b]);

    // Once the view has shown a row from a later snapshot, an earlier page never replaces it.
    const firstNew = shown.indexOf("new");
    expect(firstNew === -1 ? [] : shown.slice(firstNew), `row 3 as the view showed it: ${shown.join(" → ")}`).toEqual(
      firstNew === -1 ? [] : shown.slice(firstNew).map(() => "new"),
    );
    // The calls ran one after the other: the second asked for the page after the first's.
    expect(requests.map((r) => r.past)).toEqual([2, 4]);
    expect((sub.collection.toArray as unknown as Row[]).map((r) => Number(r.id)).sort((a, b) => a - b)).toEqual([
      1, 2, 3, 4,
    ]);
    await sub.close();
  });
});

describe("deleteShapeWithRetry", () => {
  it('treats "not found" as success (shape already dropped) without retrying', async () => {
    let calls = 0;
    const trpc = {
      shapes: {
        delete: {
          mutate: async () => {
            calls++;
            throw Object.assign(new Error("shape x not found"), { data: { code: "NOT_FOUND", httpStatus: 404 } });
          },
        },
      },
    };
    await deleteShapeWithRetry(trpc as never, "x");
    expect(calls).toBe(1);
  });

  it("retries a transient failure with backoff until the delete lands", async () => {
    let calls = 0;
    const trpc = {
      shapes: {
        delete: {
          mutate: async () => {
            calls++;
            if (calls === 1) throw new Error("ECONNRESET");
          },
        },
      },
    };
    await deleteShapeWithRetry(trpc as never, "x");
    expect(calls).toBe(2);
  });
});

describe("window ordering agrees with the engine, not with UTF-16", () => {
  it('compares strings by code point, where the page (COLLATE "C") puts them', () => {
    // The reproduction: JavaScript's `<` compares UTF-16 code units, so the emoji's leading
    // surrogate (D83D) sorts before U+E000 — while PostgreSQL, the engine's evaluator and this
    // comparator all put U+1F600 after it.
    const emoji = String.fromCodePoint(0x1f600);
    const privateUse = String.fromCodePoint(0xe000);
    expect(emoji < privateUse).toBe(true);
    expect(cmpCodePoints("\uE000", "\u{1F600}")).toBeLessThan(0);
    expect(cmpCodePoints("\u{1F600}", "\uE000")).toBeGreaterThan(0);
  });

  it("is a total order: equality, prefixes, and the ordinary ASCII case", () => {
    expect(cmpCodePoints("", "")).toBe(0);
    expect(cmpCodePoints("abc", "abc")).toBe(0);
    expect(cmpCodePoints("ab", "abc")).toBeLessThan(0);
    expect(cmpCodePoints("abc", "ab")).toBeGreaterThan(0);
    expect(cmpCodePoints("", "a")).toBeLessThan(0);
    expect(cmpCodePoints("a", "b")).toBeLessThan(0);
  });

  it("orders rows by code point on a text column", () => {
    const cmp = makeCmp("id", { col: "label" }, () => "text");
    const first: Row = { id: 1, label: "\uE000" };
    const second: Row = { id: 2, label: "\u{1F600}" };
    expect(cmp(first, second)).toBeLessThan(0);
    expect(cmp(second, first)).toBeGreaterThan(0);
  });

  it("orders an int column numerically whichever wire form each value arrived in", () => {
    // An `int` cell is `number | string`: a bigint past 2^53 arrives as an exact decimal string.
    // The COLUMN TYPE decides the comparison, so a mixed pair still compares numerically...
    const cmp = makeCmp("id", { col: "amount" }, () => "int");
    const small: Row = { id: 1, amount: 9 };
    const big: Row = { id: 2, amount: "9007199254740993" };
    const bigger: Row = { id: 3, amount: "9007199254740994" };
    expect(cmp(small, big)).toBeLessThan(0);
    expect(cmp(big, bigger)).toBeLessThan(0);
    expect(cmp(bigger, big)).toBeGreaterThan(0);
    // Same row identity and same value: a tie all the way through the pk tiebreaker.
    expect(cmp(big, { id: 2, amount: "9007199254740993" })).toBe(0);

    // ...where a code-point comparison would order '10' before '9'.
    expect(cmp({ id: 5, amount: 10 }, { id: 6, amount: "9" })).toBeGreaterThan(0);
  });

  it('a text column holding digits is still text: "10" sorts before "9"', () => {
    const cmp = makeCmp("id", { col: "label" }, () => "text");
    expect(cmp({ id: 1, label: "10" }, { id: 2, label: "9" })).toBeLessThan(0);
  });
});

// A renewal is a create, so one still in flight when `close()` releases the subscription would land
// after it and re-take the claim — a subscription nothing will ever release again, pinning the
// shared shape until its lease lapses. `stop()` is what closes that window (ADR-0008).
describe("lease renewal keeper", () => {
  it("stop() waits for a renewal already in flight, so a close cannot be overtaken", async () => {
    const events: string[] = [];
    let settle: (() => void) | undefined;
    const keeper = startLeaseRenewal(0, () => {
      events.push("renew:start");
      return new Promise<void>((resolve) => {
        settle = () => {
          events.push("renew:done");
          resolve();
        };
      });
    });

    const renewing = keeper.renew();
    const stopping = keeper.stop().then(() => events.push("stopped"));
    // Nothing has finished yet: `stop()` must still be waiting on the in-flight renewal.
    await new Promise((r) => setTimeout(r, 10));
    expect(events).toEqual(["renew:start"]);

    settle!();
    await Promise.all([renewing, stopping]);
    expect(events, "the release may only proceed once the renewal has landed").toEqual([
      "renew:start",
      "renew:done",
      "stopped",
    ]);
  });

  it("renew() after stop() is a no-op: a closed materialization does not resurrect its claim", async () => {
    let calls = 0;
    const keeper = startLeaseRenewal(0, async () => {
      calls += 1;
    });
    await keeper.renew();
    expect(calls).toBe(1);

    await keeper.stop();
    await keeper.renew();
    await keeper.renew();
    expect(calls, "every renewal after the close is dropped").toBe(1);
  });

  it("a failing renewal never rejects stop(): the close path must not inherit it", async () => {
    const keeper = startLeaseRenewal(0, () => Promise.reject(new Error("storage is down")));
    await expect(keeper.renew()).rejects.toThrow("storage is down");
    await expect(keeper.stop()).resolves.toBeUndefined();
  });
});
