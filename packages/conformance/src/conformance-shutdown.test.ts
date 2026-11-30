// A `SIGTERM` is not a kill (issue #16). The engine drains: `GET /ready` turns 503 first so a load
// balancer stops routing to it, the accept loop closes, every parked long-poll comes back at once,
// the ingestor finishes the commit it is APPENDING, the sequencer finishes its batch and writes a
// final checkpoint, and the process exits 0 — all inside a bounded grace period.
//
// What is asserted here, end to end against the live engine, real Postgres and the real
// durable-streams server:
//
//   1. the drain finishes in seconds, without waiting for a client long-polling durable-streams
//      directly — the engine is not in that request's path, and an engine that waited for its
//      readers would sit out a pod's whole `terminationGracePeriodSeconds`;
//   2. `/ready` answers 503 during the drain while `/health` stays 200 — the liveness/readiness
//      split doing its job;
//   3. the process exits 0 inside the grace period;
//   4. after a restart the shape is STILL maintained (a new insert arrives) and holds no duplicates:
//      streams are never closed or retired on shutdown, and the final checkpoint means the restart
//      does not replay a storm of already-applied changes;
//   5. a `SIGTERM` landing while a large transaction is mid-commit converges after the restart with
//      no duplicates either — the ingestor either finished the chunked append (and acknowledged) or
//      finished nothing (and Postgres re-delivers).

import { afterEach, describe, expect, it } from "bun:test";
import { createServer, request } from "node:http";

import type { Row, Schema, StreamEnvelope } from "@circuits/protocol";

import { createShape, foldStream, pgQuery, waitFor } from "./engine-native.js";
import { bootHarness, type BootOptions, drainEngine, type Harness } from "./harness.js";

const schema: Schema = {
  tables: {
    items: {
      columns: { id: { type: "int" }, n: { type: "int" }, label: { type: "text" } },
      primaryKey: "id",
    },
  },
};

/** Matches every row the table ever holds here, so "the shape is gone" is never "the shape is empty". */
const matchAll = { col: "n", op: "gte", value: 0 };

let h: Harness | undefined;
afterEach(async () => {
  await h?.shutdown();
  h = undefined;
});

async function boot(opts: BootOptions = {}): Promise<Harness> {
  h = await bootHarness(schema, opts);
  return h;
}

const pg = (sql: string, params: unknown[] = []) => pgQuery(h!, sql, params);

async function readyStatus(url: string): Promise<{ code: number; status: string }> {
  const res = await fetch(`${url}/ready`);
  return { code: res.status, status: ((await res.json()) as { status: string }).status };
}

/** Every envelope on a stream, in order — so a duplicate is visible as a repeated key, not folded away. */
async function streamEnvelopes(streamUrl: string, start = "-1"): Promise<StreamEnvelope[]> {
  const all: StreamEnvelope[] = [];
  let offset = start;
  for (let i = 0; i < 500; i++) {
    const res = await fetch(`${streamUrl}?offset=${encodeURIComponent(offset)}`);
    if (res.status === 204) break;
    if (!res.ok) throw new Error(`GET ${streamUrl} -> ${res.status}`);
    const body = (await res.text()).trim();
    for (const env of body ? (JSON.parse(body) as StreamEnvelope[]) : []) all.push(env);
    const next = res.headers.get("stream-next-offset");
    const upToDate = res.headers.get("stream-up-to-date") !== null;
    if (!next || next === offset) break;
    offset = next;
    if (upToDate) break;
  }
  return all;
}

interface CatalogEvent {
  t: string;
  id?: string;
  seed?: {
    source_floor: { lsn: number; seq: number } | null;
    gate: { lsn: number; horizon: number; xmin: number; xmax: number; xip: number[] };
  };
  pos?: { segment: number; offset: string };
  highwater?: [number, number];
}

/** Hold only actual Offset POSTs before storage; every other request uses the real log server. */
async function startCheckpointHold(upstreamUrl: string) {
  const upstream = new URL(upstreamUrl);
  let holdOffsets = false;
  const held = new Set<() => void>();
  const blocked: CatalogEvent[] = [];
  const server = createServer((incoming, outgoing) => {
    const target = new URL(incoming.url ?? "/", upstream);
    let forwarded: ReturnType<typeof request> | undefined;
    let cancel: (() => void) | undefined;
    outgoing.once("close", () => {
      if (cancel) held.delete(cancel);
      forwarded?.destroy();
    });
    const forward = (body?: Buffer) => {
      if (outgoing.destroyed) return;
      forwarded = request(
        target,
        { method: incoming.method, headers: { ...incoming.headers, host: upstream.host } },
        (response) => {
          outgoing.writeHead(response.statusCode ?? 502, response.headers);
          response.pipe(outgoing);
        },
      );
      forwarded.on("error", (error) => {
        if (outgoing.destroyed) return;
        if (!outgoing.headersSent) outgoing.writeHead(502);
        outgoing.end(String(error));
      });
      if (body) forwarded.end(body);
      else incoming.pipe(forwarded);
    };
    if (incoming.method !== "POST" || target.pathname !== "/meta/catalog") {
      forward();
      return;
    }
    const chunks: Buffer[] = [];
    incoming.on("data", (chunk: Buffer) => chunks.push(chunk));
    incoming.once("end", () => {
      const body = Buffer.concat(chunks);
      const events = JSON.parse(body.toString()) as CatalogEvent[];
      if (holdOffsets && events.some((event) => event.t === "offset")) {
        blocked.push(...events);
        cancel = () => outgoing.destroy();
        held.add(cancel);
      } else forward(body);
    });
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("checkpoint proxy did not bind");
  return {
    url: `http://127.0.0.1:${address.port}`,
    arm: () => {
      blocked.length = 0;
      holdOffsets = true;
    },
    blocked: () => [...blocked],
    // Called only after SIGKILL. Never forward the dead process's held Offset:
    // that would strengthen its restart point after the crash being tested.
    release: () => {
      holdOffsets = false;
      for (const cancel of held) cancel();
      held.clear();
    },
    close: async () => {
      for (const cancel of held) cancel();
      held.clear();
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    },
  };
}

async function persistedCatalog(dsUrl: string): Promise<CatalogEvent[]> {
  const events: CatalogEvent[] = [];
  let offset = "-1";
  for (let i = 0; i < 100; i++) {
    const response = await fetch(`${dsUrl}/meta/catalog?offset=${encodeURIComponent(offset)}`);
    if (response.status === 204) break;
    if (!response.ok) throw new Error(`GET meta/catalog -> ${response.status}`);
    const body = (await response.text()).trim();
    if (body) events.push(...(JSON.parse(body) as CatalogEvent[]));
    const next = response.headers.get("stream-next-offset");
    if (!next || next === offset || response.headers.has("stream-up-to-date")) break;
    offset = next;
  }
  return events;
}

async function persistedCheckpoints(dsUrl: string): Promise<CatalogEvent[]> {
  return (await persistedCatalog(dsUrl)).filter((event) => event.t === "offset");
}

function sourceToken(event: StreamEnvelope): string {
  const [hi, lo] = event.headers.lsn!.split("/");
  const lsn = (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
  return lsn.toString(16).padStart(16, "0") + BigInt(event.headers.seq!).toString(16).padStart(16, "0");
}

/**
 * Every key on the stream appears EXACTLY once.
 *
 * `foldStream` cannot see a duplicate — it is a Map, so a re-appended row overwrites itself and the
 * fold looks perfect. Duplicates are the whole risk a restart carries (a re-delivered commit, a
 * replayed checkpoint window), so they have to be counted on the raw envelope list. Every row in
 * these tests is written exactly once, so "exactly one envelope per key" is the correct bar; a
 * second envelope for a key means the shutdown cost a client a duplicate.
 */
async function expectEachKeyExactlyOnce(streamUrl: string, expectedKeys: number): Promise<void> {
  const counts = new Map<string, number>();
  for (const e of await streamEnvelopes(streamUrl)) counts.set(e.key, (counts.get(e.key) ?? 0) + 1);
  const repeated = [...counts].filter(([, n]) => n > 1);
  expect(repeated.slice(0, 10), `${repeated.length} key(s) were appended more than once (first 10 shown)`).toEqual([]);
  expect(counts.size, "every key that should be on the stream is").toBe(expectedKeys);
}

/**
 * Nothing was lost, and whatever is on the stream twice is a REPLAY of what was already there.
 *
 * This is the bar after a FORCED exit, and it is deliberately lower than
 * {@link expectEachKeyExactlyOnce}. The sequencer's checkpoint is lazy (at most every ~2 s of change)
 * and only a shutdown that completes writes a final one, so an exit that cuts the shutdown short can
 * leave the durable checkpoint behind what the shape stream already holds. The restart then replays
 * from that checkpoint and appends those envelopes again: `shutdown.rs` calls it "a replay (correct,
 * but wasteful)". Whether it happens depends on where the last lazy checkpoint fell, so exactly-once
 * is not something a forced exit can promise, and asserting it made this test fail whenever the exit
 * landed inside that window (docs/backlog/0011).
 *
 * What a forced exit DOES promise is that a replayed envelope says exactly what the original said.
 */
async function expectNothingLostAndOnlyReplays(streamUrl: string, expectedKeys: number): Promise<void> {
  const byKey = new Map<string, string[]>();
  for (const e of await streamEnvelopes(streamUrl)) {
    // The offset is stamped by the log server on read and differs for every append; everything else
    // is the engine's, and a replay must reproduce it.
    const { offset: _offset, ...headers } = e.headers;
    const said = JSON.stringify({ type: e.type, value: e.value ?? null, headers });
    byKey.set(e.key, [...(byKey.get(e.key) ?? []), said]);
  }
  for (const [key, said] of byKey) {
    expect(new Set(said).size, `key ${key} was appended with different contents: ${said.join(" | ")}`).toBe(1);
  }
  expect(byKey.size, "every key that should be on the stream is").toBe(expectedKeys);
}

describe("graceful shutdown (SIGTERM)", () => {
  it("a hard stop must not replay an older same-key value onto a caught-up consumer", async () => {
    let checkpoint: Awaited<ReturnType<typeof startCheckpointHold>> | undefined;
    await boot({
      durableStreamsDurability: "wal",
      wrapEngineDs: async (upstream) => (checkpoint = await startCheckpointHold(upstream)),
    });
    await pg("INSERT INTO items (id, n, label) VALUES (1, 1, 'baseline')");
    await pg("INSERT INTO items (id, n, label) VALUES ($1, $2, $3)", [2, -1, "checkpoint-marker"]);
    await drainEngine(h!);
    const shape = await createShape(h!, { table: "items", where: matchAll });
    await waitFor(async () => (await foldStream(shape.streamUrl)).get("1")?.n === 1, "baseline backfill");
    checkpoint!.arm();
    const beforeCheckpoint = await persistedCheckpoints(h!.dsUrl);

    await pg("UPDATE items SET n = 2, label = 'older' WHERE id = 1");
    await drainEngine(h!);
    await waitFor(async () => (await foldStream(shape.streamUrl)).get("1")?.n === 2, "acknowledged older version");
    await pg("UPDATE items SET n = 3, label = 'newer' WHERE id = 1");
    await drainEngine(h!);
    await waitFor(async () => (await foldStream(shape.streamUrl)).get("1")?.n === 3, "acknowledged newer version");
    // The lazy checkpoint needs tracked change-log movement after its 2s
    // interval. The drain sentinel alone is not table data; change a real row
    // outside this shape until the proxy observes an actual Offset POST.
    let markerVersion = 0;
    await waitFor(async () => {
      if (checkpoint!.blocked().length > 0) return true;
      await pg("UPDATE items SET label = $1 WHERE id = $2", [`checkpoint-marker-${++markerVersion}`, 2]);
      await drainEngine(h!);
      return checkpoint!.blocked().length > 0;
    }, "an actual checkpoint append to be held before persistence");
    const preKill = await streamEnvelopes(shape.streamUrl);
    const seen = preKill.filter((event) => event.key === "1").map((event) => event.value?.n);
    const tail = await fetch(shape.streamUrl, { method: "HEAD" });
    const consumerOffset = tail.headers.get("stream-next-offset");
    await tail.text();
    const afterCheckpoint = await persistedCheckpoints(h!.dsUrl);
    expect(seen, "both real SQL updates reached the shape before the hard stop").toEqual([1, 2, 3]);
    expect(checkpoint!.blocked().length, "the proxy saw a real sequencer checkpoint").toBeGreaterThan(0);
    expect(afterCheckpoint, "the held Offset never reached durable catalog storage").toEqual(beforeCheckpoint);
    expect(consumerOffset, "the caught-up consumer records its acknowledged DS byte offset").not.toBeNull();

    let killedCheckpoint: CatalogEvent[] = [];
    await h!.restartEngine(async () => {
      killedCheckpoint = await persistedCheckpoints(h!.dsUrl);
      checkpoint!.release();
    });
    expect(
      killedCheckpoint,
      "the catalog frontier stays unchanged after SIGKILL and before the new engine boots",
    ).toEqual(beforeCheckpoint);
    await drainEngine(h!);
    const replayed = await streamEnvelopes(shape.streamUrl, consumerOffset!);
    const wire = replayed.filter((event) => event.key === "1");
    const versions = [3, ...wire.map((event) => event.value?.n)];
    const finalRows = await foldStream(shape.streamUrl);
    const oracle = await pg("SELECT id, n, label FROM items WHERE n >= $1 ORDER BY id", [0]);
    expect(finalRows.get("1"), "no loss: the full fold converges to Postgres after restart").toMatchObject(oracle[0]!);
    expect(finalRows.size).toBe(oracle.length);
    expect(
      wire,
      `a caught-up consumer must not receive replayed old/duplicate versions at new DS offsets; values=${JSON.stringify(versions)}`,
    ).toEqual([]);
  });

  it.each(["routed equality", "changes-only", "empty snapshot"] as const)(
    "plain delivery coverage survives a hard stop for %s",
    async (kind) => {
      let checkpoint: Awaited<ReturnType<typeof startCheckpointHold>> | undefined;
      await boot({
        durableStreamsDurability: "wal",
        wrapEngineDs: async (upstream) => (checkpoint = await startCheckpointHold(upstream)),
      });
      await pg("INSERT INTO items (id, n, label) VALUES ($1, $2, $3)", [2, -1, "marker"]);
      if (kind !== "empty snapshot")
        await pg("INSERT INTO items (id, n, label) VALUES ($1, $2, $3)", [1, 1, "before-create"]);
      await drainEngine(h!);
      const shape = await createShape(h!, {
        table: "items",
        where: kind === "routed equality" ? { col: "id", op: "eq", value: 1 } : matchAll,
        changesOnly: kind === "changes-only",
      });
      const witness = (await persistedCatalog(h!.dsUrl)).find(
        (event) => event.t === "seeded" && event.id === shape.shapeId,
      );
      expect(
        witness?.seed,
        "the actual seed coverage is durable before create ACK, including no-output seeds",
      ).toBeDefined();
      expect(witness!.seed!.source_floor, "registration captured previously sequenced source history").not.toBeNull();
      if (kind === "changes-only") expect(witness!.seed!.gate.xmax).toBe(0);
      else {
        expect(witness!.seed!.gate.xmax).toBeGreaterThan(0);
        expect(witness!.seed!.gate.horizon).toBeGreaterThan(0);
      }
      const initialHead = await fetch(shape.streamUrl, { method: "HEAD" });
      expect(initialHead.headers.get("stream-seq-guard")).toBe("durable-v1");
      expect(
        initialHead.headers.get("stream-seq"),
        "a backfill/empty seed has no invented live output origin",
      ).toBeNull();
      await initialHead.text();
      const expectedInitial = kind === "routed equality" ? [1] : [];
      expect((await streamEnvelopes(shape.streamUrl)).map((event) => event.value?.n)).toEqual(expectedInitial);

      checkpoint!.arm();
      const before = await persistedCheckpoints(h!.dsUrl);
      if (kind === "changes-only") {
        const source = (await streamEnvelopes(`${h!.dsUrl}/changes/0`)).find(
          (event) => event.key === "1" && event.value?.n === 1,
        )!;
        expect(source.headers.lsn, "the excluded pre-create value really exists in source history").toBeDefined();
        const checkpointHighwater = before.at(-1)?.highwater;
        if (checkpointHighwater) {
          const token =
            BigInt(checkpointHighwater[0]).toString(16).padStart(16, "0") +
            BigInt(checkpointHighwater[1]).toString(16).padStart(16, "0");
          expect(token < sourceToken(source), "setup retains pre-create history beyond the durable checkpoint").toBe(
            true,
          );
        }
      }
      if (kind === "routed equality") {
        for (const n of [2, 3]) {
          await pg("UPDATE items SET n = $1, label = $2 WHERE id = $3", [n, `version-${n}`, 1]);
          await drainEngine(h!);
          await waitFor(async () => (await foldStream(shape.streamUrl)).get("1")?.n === n, `routed version ${n}`);
        }
      }
      const waitCheckpoint = async (phase: number) => {
        let version = 0;
        await waitFor(async () => {
          if (checkpoint!.blocked().length) return true;
          await pg("UPDATE items SET label = $1 WHERE id = $2", [`marker-${phase}-${++version}`, 2]);
          await drainEngine(h!);
          return checkpoint!.blocked().length > 0;
        }, "an actual catalog Offset to be intercepted");
      };
      await waitCheckpoint(1);
      expect(await persistedCheckpoints(h!.dsUrl)).toEqual(before);
      const tail = await fetch(shape.streamUrl, { method: "HEAD" });
      const offset = tail.headers.get("stream-next-offset")!;
      await tail.text();
      let afterKill: CatalogEvent[] = [];
      await h!.restartEngine(async () => {
        afterKill = await persistedCheckpoints(h!.dsUrl);
        checkpoint!.release();
      });
      expect(afterKill).toEqual(before);
      await drainEngine(h!);
      expect(
        await streamEnvelopes(shape.streamUrl, offset),
        "no pre-create value or delivered prefix is appended at a new offset",
      ).toEqual([]);

      // A no-output seed must still allow its first genuinely new effect after restoration.
      // The routed variant also proves the stream remains maintained after receipt filtering.
      checkpoint!.arm();
      const secondBefore = await persistedCheckpoints(h!.dsUrl);
      const n = kind === "routed equality" ? 4 : 2;
      if (kind === "empty snapshot")
        await pg("INSERT INTO items (id, n, label) VALUES ($1, $2, $3)", [1, n, "after-restart"]);
      else await pg("UPDATE items SET n = $1, label = $2 WHERE id = $3", [n, "after-restart", 1]);
      await drainEngine(h!);
      await waitFor(
        async () => (await foldStream(shape.streamUrl)).get("1")?.n === n,
        "new output after seed restoration",
      );
      const wire = await streamEnvelopes(shape.streamUrl);
      expect(wire.map((event) => event.value?.n)).toEqual(kind === "routed equality" ? [1, 2, 3, 4] : [2]);
      const head = await fetch(shape.streamUrl, { method: "HEAD" });
      const secondOffset = head.headers.get("stream-next-offset")!;
      expect(head.headers.get("stream-seq"), "the receipt is the actual final source origin").toBe(
        sourceToken(wire.at(-1)!),
      );
      await head.text();
      await waitCheckpoint(2);
      expect(await persistedCheckpoints(h!.dsUrl)).toEqual(secondBefore);
      await h!.restartEngine(async () => {
        afterKill = await persistedCheckpoints(h!.dsUrl);
        checkpoint!.release();
      });
      expect(afterKill).toEqual(secondBefore);
      await drainEngine(h!);
      expect(
        await streamEnvelopes(shape.streamUrl, secondOffset),
        "a second hard stop preserves the same receipt",
      ).toEqual([]);
      expect((await foldStream(shape.streamUrl)).get("1")?.n).toBe(n);
    },
  );

  it("drains readiness, exits 0 without waiting on storage long-polls, and keeps the shape maintained", async () => {
    await boot();
    const shape = await createShape(h!, { table: "items", where: matchAll });
    await pg("INSERT INTO items (id, n, label) VALUES (1, 1, $1)", ["one"]);
    await drainEngine(h!);
    await waitFor(async () => (await foldStream(shape.streamUrl)).has("1"), "the first insert to reach the shape");

    // The tail of the idle stream, where the long-poll below parks.
    const tail = await fetch(`${shape.streamUrl}?offset=-1`);
    const tailOffset = tail.headers.get("stream-next-offset") ?? "-1";
    await tail.text();

    const t0 = Date.now();
    // A raw durable-streams long-poll, parked directly on the storage server (past the engine
    // entirely). It exists to prove a NEGATIVE: a client tailing storage cannot pin the engine's
    // shutdown, because the engine is not in that request's path at all. Its own window belongs to
    // the durable-streams server and is deliberately not asserted on.
    let rawPollDone = false;
    const rawPollAbort = new AbortController();
    const rawPoll = fetch(`${shape.streamUrl}?offset=${encodeURIComponent(tailOffset)}&live=long-poll`, {
      signal: rawPollAbort.signal,
    })
      .then(async (res) => {
        await res.text();
        rawPollDone = true;
      })
      .catch(() => {
        // Aborted at the end of the test (see below) — not a completion.
      });

    // Let the request actually reach the storage server and park.
    await new Promise((r) => setTimeout(r, 500));
    expect((await readyStatus(h!.engineUrl)).code).toBe(200);

    const signalledAt = Date.now();
    h!.signalEngine("SIGTERM");

    // `/ready` must go 503 `shutting_down` while `/health` stays 200 — poll fast, the whole drain
    // is meant to be short.
    let sawDraining = false;
    let healthStayedOk = true;
    const deadline = Date.now() + 5000;
    while (Date.now() < deadline) {
      try {
        const r = await readyStatus(h!.engineUrl);
        if (r.code === 503 && r.status === "shutting_down") {
          sawDraining = true;
          healthStayedOk = (await fetch(`${h!.engineUrl}/health`)).status === 200;
          break;
        }
      } catch {
        break; // the port closed before we caught the window
      }
      await new Promise((r) => setTimeout(r, 10));
    }

    expect(sawDraining, "/ready must answer 503 shutting_down during the drain").toBe(true);
    expect(healthStayedOk, "/health (liveness) must stay 200 while draining").toBe(true);

    const exit = await h!.waitForEngineExit(30000);
    const shutdownMs = Date.now() - signalledAt;
    expect(exit.code, `engine exited ${JSON.stringify(exit)} after ${Date.now() - t0}ms`).toBe(0);
    expect(exit.signal).toBeNull();
    expect(
      shutdownMs,
      "the whole drain must finish well inside the 25s grace (and inside a k8s terminationGracePeriodSeconds: 30)",
    ).toBeLessThan(15000);
    expect(rawPollDone, "the engine must not have waited for a client long-polling durable-streams directly").toBe(
      false,
    );
    // Cancel it rather than waiting out the storage server's own (much longer) long-poll window —
    // it has already served its purpose.
    rawPollAbort.abort();
    await rawPoll;

    // Streams are NOT retired on shutdown: the shape's stream is still there, still holds its row.
    expect((await foldStream(shape.streamUrl)).has("1")).toBe(true);

    // ...and a restart continues it: the restored shape maintains a new insert, and the stream holds
    // no duplicate of the row it already had (the final checkpoint means no replay storm).
    await h!.startEngine();
    await pg("INSERT INTO items (id, n, label) VALUES (2, 2, $1)", ["two"]);
    await drainEngine(h!);
    await waitFor(
      async () => (await foldStream(shape.streamUrl)).has("2"),
      "a post-restart insert to reach the shape restored from the catalog",
    );
    await expectEachKeyExactlyOnce(shape.streamUrl, 2);
  });

  it("a SECOND signal during the grace stops waiting and exits non-zero", async () => {
    // A long readiness-drain window makes the grace period observable: the engine is still in it,
    // deliberately holding the port open for a load balancer, when the second signal lands. That is
    // exactly the situation an impatient operator (or a kubelet whose own grace is running out) is
    // in, and the contract is "stop now" — a non-zero exit that says the drain did not complete,
    // not a silent 0.
    await boot({ engineEnv: { CIRCUITS_SHUTDOWN_DRAIN_SECS: "10" } });
    const shape = await createShape(h!, { table: "items", where: matchAll });
    await pg("INSERT INTO items (id, n, label) VALUES (1, 1, $1)", ["one"]);
    await drainEngine(h!);
    await waitFor(async () => (await foldStream(shape.streamUrl)).has("1"), "the insert to reach the shape");

    h!.signalEngine("SIGTERM");
    // Wait until the drain is observably under way, then interrupt it.
    await waitFor(
      async () => (await readyStatus(h!.engineUrl)).status === "shutting_down",
      "/ready to report draining",
    );
    h!.signalEngine("SIGTERM");

    const exit = await h!.waitForEngineExit(20000);
    expect(exit.code, `a second signal must not exit 0 (got ${JSON.stringify(exit)})`).not.toBe(0);
    expect(exit.code, "the forced-shutdown exit code").toBe(70);
    expect(h!.engineStderr()).toContain("second SIGTERM");

    // Nothing is corrupted by cutting the drain short: a restart resumes the stream from the
    // previous checkpoint. The exit came before the final checkpoint a completed shutdown writes,
    // so the first row may be replayed onto the stream; it must not be lost or changed.
    await h!.startEngine();
    await pg("INSERT INTO items (id, n, label) VALUES (2, 2, $1)", ["two"]);
    await drainEngine(h!);
    await waitFor(
      async () => (await foldStream(shape.streamUrl)).has("2"),
      "a post-restart insert to reach the shape after a forced shutdown",
    );
    await expectNothingLostAndOnlyReplays(shape.streamUrl, 2);
  });

  it("a SIGTERM during a large transaction converges after the restart with no duplicates", async () => {
    // The large-transaction knobs from `conformance-large-txn.test.ts`: 4 KiB of buffered changes
    // and a 16 KiB append budget make a few thousand small rows the multi-gigabyte UPDATE ADR-0003
    // is about — the ingestor spills and the commit goes out in many chunks.
    await boot({
      engineEnv: {
        CIRCUITS_TXN_MEMORY_BYTES: "4096",
        CIRCUITS_CHANGES_APPEND_BYTES: "16384",
      },
    });
    const shape = await createShape(h!, { table: "items", where: matchAll });

    const ROWS = 20000;
    // One transaction, big enough that appending it is a long phase rather than an instant: 20k
    // rows against a 16 KiB append budget is well over a thousand chunk POSTs.
    //
    // The signal is sent once the INSERT has COMMITTED, which is when the ingestor is decoding and
    // appending it — the window this test exists for. (Signalling before the commit, as this used
    // to, usually landed before Postgres had delivered anything at all, which tests much less.)
    // Either way the assertions hold: the ingestor is mid-buffer (nothing acknowledged, so the
    // whole transaction is re-delivered) or mid-chunked-append (which runs to completion and is
    // de-duplicated by the sequencer's highwater on replay). Both must converge, exactly once.
    await pg(`INSERT INTO items (id, n, label) SELECT g, g, 'row-' || g FROM generate_series(1, $1) AS g`, [ROWS]);
    h!.signalEngine("SIGTERM");

    const exit = await h!.waitForEngineExit(40000);
    expect(exit.code, `engine exited ${JSON.stringify(exit)}`).toBe(0);

    await h!.startEngine();
    await drainEngine(h!, 60000);
    await waitFor(
      async () => (await foldStream(shape.streamUrl)).size === ROWS,
      `all ${ROWS} rows of the interrupted transaction to converge`,
      60000,
    );

    const rows = await foldStream(shape.streamUrl);
    expect(rows.size).toBe(ROWS);
    const oracle = (await pg("SELECT id, n, label FROM items ORDER BY id")) as Row[];
    expect(oracle.length).toBe(ROWS);
    for (const r of oracle) {
      expect(rows.get(String(r.id))).toMatchObject({ id: r.id, n: r.n, label: r.label });
    }
    // The fold above CANNOT see a duplicate (it is a Map). This can: the interrupted transaction
    // must land exactly once, whether it was re-delivered whole or resumed from the checkpoint.
    await expectEachKeyExactlyOnce(shape.streamUrl, ROWS);
  });
});
