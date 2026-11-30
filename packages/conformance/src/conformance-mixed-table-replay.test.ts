import { afterEach, expect, it } from "bun:test";
import { createServer, request } from "node:http";

import type { Schema, StreamEnvelope } from "@circuits/protocol";
import pg from "pg";

import { createShape, pgQuery, waitFor } from "./engine-native.js";
import { bootHarness, drainEngine, engineChangesSegment, type Harness } from "./harness.js";
import { startPostgresFixture } from "./postgres-fixture.js";

const schema: Schema = {
  tables: {
    items: { columns: { id: { type: "int" }, label: { type: "text" } }, primaryKey: "id" },
  },
};

/** Forward the first change-log append after arming. Hold later appends before storage. */
async function startAppendHold(upstreamUrl: string) {
  const upstream = new URL(upstreamUrl);
  let appends: number | undefined;
  const server = createServer((incoming, outgoing) => {
    const target = new URL(incoming.url ?? "/", upstream);
    if (appends !== undefined && incoming.method === "POST" && target.pathname.startsWith("/changes/")) {
      appends += 1;
      if (appends > 1) {
        incoming.resume();
        return;
      }
    }
    const forwarded = request(
      target,
      { method: incoming.method, headers: { ...incoming.headers, host: upstream.host } },
      (response) => {
        outgoing.writeHead(response.statusCode ?? 502, response.headers);
        response.pipe(outgoing);
      },
    );
    outgoing.once("close", () => forwarded.destroy());
    forwarded.on("error", () => {
      if (outgoing.destroyed) return;
      if (!outgoing.headersSent) outgoing.writeHead(502);
      outgoing.end();
    });
    incoming.pipe(forwarded);
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("change-log append hold did not bind");
  return {
    url: `http://127.0.0.1:${address.port}`,
    arm: () => {
      appends = 0;
    },
    blocked: () => appends !== undefined && appends > 1,
    disarm: () => {
      appends = undefined;
    },
    close: async () => {
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) => server.close((error) => (error ? reject(error) : resolve())));
    },
  };
}

async function envelopes(url: string): Promise<StreamEnvelope[]> {
  const all: StreamEnvelope[] = [];
  let offset = "-1";
  while (true) {
    const response = await fetch(`${url}?offset=${encodeURIComponent(offset)}`);
    if (response.status === 204) return all;
    if (!response.ok) throw new Error(`GET ${url} -> ${response.status}`);
    all.push(...((await response.json()) as StreamEnvelope[]));
    if (response.headers.has("stream-up-to-date")) return all;
    const next = response.headers.get("stream-next-offset");
    if (!next || next === offset) throw new Error(`GET ${url}: stream offset did not advance`);
    offset = next;
  }
}

async function trackedTables(h: Harness): Promise<string[]> {
  const response = await fetch(`${h.engineUrl}/tables`);
  if (!response.ok) throw new Error(`GET /tables -> ${response.status}`);
  const { tables } = (await response.json()) as { tables: { table: string }[] };
  return tables.map(({ table }) => table);
}

let harness: Harness | undefined;
afterEach(async () => {
  await harness?.shutdown();
  harness = undefined;
});

it("replays a partial mixed-table transaction when a wildcard discovers its new table at restart", async () => {
  let hold!: Awaited<ReturnType<typeof startAppendHold>>;
  const h = (harness = await bootHarness(schema, {
    durableStreamsDurability: "wal",
    engineEnv: {
      CIRCUITS_PG_TABLES: "public.*",
      CIRCUITS_SCHEMA_RECONCILE_SECS: "0",
      CIRCUITS_CHANGES_APPEND_BYTES: "1",
    },
    wrapEngineDs: async (upstream) => (hold = await startAppendHold(upstream)),
  }));
  const shape = await createShape(h, { table: "items" });
  const shapeUrl = `${h.dsUrl}/${shape.streamPath}`;
  const segment = await engineChangesSegment(h.engineUrl);
  expect(segment).not.toBeNull();
  const changesUrl = `${h.dsUrl}/changes/${segment}`;
  await pgQuery(
    h,
    `
    CREATE TABLE late_items (id int PRIMARY KEY);
    ALTER TABLE late_items REPLICA IDENTITY FULL;
  `,
  );
  expect(await trackedTables(h)).not.toContain("public.late_items");
  await drainEngine(h);

  hold.arm();
  await pgQuery(
    h,
    `
    BEGIN;
    INSERT INTO late_items VALUES (10);
    INSERT INTO items VALUES (1, 'first'), (2, 'second');
    COMMIT;
  `,
  );
  await waitFor(hold.blocked, "the second change-log append to reach the hold");
  const prefix = await envelopes(changesUrl);
  expect(prefix.map(({ key }) => key)).toEqual(["1"]);
  expect(prefix[0]?.headers.last).not.toBe(true);
  expect(await envelopes(shapeUrl)).toEqual([]);

  await h.restartEngine(async () => hold.disarm());
  expect(await trackedTables(h)).toContain("public.late_items");
  await drainEngine(h);
  expect((await fetch(`${h.engineUrl}/shapes/${shape.shapeId}`)).status).toBe(200);
  // Reading the raw envelopes exposes a duplicate that a materialized key-value view would hide.
  const keys = (await envelopes(shapeUrl)).map(({ key }) => key);
  expect(keys).toEqual(["1", "2"]);
});

it("keeps a fully delivered mixed-table transaction deduplicated after PostgreSQL rewinds its slot", async () => {
  const postgres = startPostgresFixture({ durable: true });
  const previousUrl = process.env.CIRCUITS_TEST_PG_URL;
  process.env.CIRCUITS_TEST_PG_URL = postgres.url;
  let h: Harness | undefined;
  let openWriter: pg.Client | undefined;
  try {
    h = await bootHarness(schema, {
      durableStreamsDurability: "wal",
      engineEnv: { CIRCUITS_PG_TABLES: "public.*", CIRCUITS_SCHEMA_RECONCILE_SECS: "0" },
    });
    const shape = await createShape(h, { table: "items" });
    const shapeUrl = `${h.dsUrl}/${shape.streamPath}`;
    await pgQuery(h, "CREATE TABLE late_items (id int PRIMARY KEY)");
    await pgQuery(h, "ALTER TABLE late_items REPLICA IDENTITY FULL");
    await drainEngine(h);
    // Keep the oldest writer fixed until the crash. Otherwise a later running-xacts record
    // can advance the slot's restart position and save its confirmed position between checkpoints.
    openWriter = new pg.Client({ connectionString: h.pgUrl });
    openWriter.on("error", () => {}); // Immediate PostgreSQL shutdown disconnects this session.
    await openWriter.connect();
    await openWriter.query("BEGIN; SELECT pg_current_xact_id()");
    await pgQuery(h, "CHECKPOINT");
    // Let the sender acknowledge the checkpoint's running-xacts record before the mixed commit.
    const [checkpoint] = await pgQuery(h, "SELECT pg_current_wal_insert_lsn()::text AS lsn");
    const source = h;
    const confirmed = async (bound: unknown) =>
      (
        await pgQuery(
          source,
          "SELECT confirmed_flush_lsn >= $2::pg_lsn AS passed FROM pg_replication_slots WHERE slot_name = $1",
          [source.slot, bound],
        )
      )[0]?.passed;
    await drainEngine(h);
    await waitFor(async () => (await confirmed(checkpoint?.lsn)) === true, "Postgres to confirm the checkpoint");
    await pgQuery(
      h,
      `
      BEGIN;
      INSERT INTO late_items VALUES (10);
      INSERT INTO items VALUES (1, 'first'), (2, 'second');
      COMMIT;
    `,
    );
    await drainEngine(h);
    const original = await envelopes(shapeUrl);
    expect(original.map(({ key }) => key)).toEqual(["1", "2"]);
    const lsn = original[0]?.headers.lsn;
    expect(lsn).toBeString();
    await waitFor(async () => (await confirmed(lsn)) === true, "Postgres to confirm the mixed commit");
    // Freeze the consumer so it cannot reconnect between crash recovery and the slot observation.
    await h.oracle.close();
    h.signalEngine("SIGSTOP");
    postgres.restartAfterCrash();
    await h.restartEngine(async () => {
      expect(await confirmed(lsn)).toBe(false);
    });
    expect(await trackedTables(h)).toContain("public.late_items");
    await drainEngine(h);
    expect(await envelopes(shapeUrl)).toEqual(original);
    await pgQuery(h, "INSERT INTO items VALUES (3, 'after recovery')");
    await drainEngine(h);
    expect((await envelopes(shapeUrl)).map(({ key }) => key)).toEqual(["1", "2", "3"]);
  } finally {
    try {
      await openWriter?.end();
      await h?.shutdown();
    } finally {
      if (previousUrl === undefined) delete process.env.CIRCUITS_TEST_PG_URL;
      else process.env.CIRCUITS_TEST_PG_URL = previousUrl;
      postgres.stop();
    }
  }
});
