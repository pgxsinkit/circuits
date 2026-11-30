import { afterEach, expect, it } from "bun:test";

import type { Schema } from "@circuits/protocol";
import pgpkg from "pg";

import { createShape, foldStream, pgQuery, streamKeys, waitFor } from "./engine-native.js";
import { bootHarness, drainEngine, type Harness } from "./harness.js";

const schema: Schema = {
  tables: { items: { columns: { id: { type: "int" } }, primaryKey: "id" } },
};

let h: Harness | undefined;
afterEach(async () => {
  await h?.shutdown();
  h = undefined;
});

function reload(harness: Harness): Promise<Response> {
  return fetch(`${harness.engineUrl}/tables/reload`, { method: "POST" });
}

it("admits new selected tables after overlapping writes settle and retains existing streams", async () => {
  h = await bootHarness(schema, { engineEnv: { CIRCUITS_PG_TABLES: "public.*" } });
  const harness = h;
  const items = await createShape(h, { table: "items" });
  await pgQuery(h, "CREATE TABLE members (id int PRIMARY KEY, active boolean NOT NULL)");
  await pgQuery(h, "CREATE SCHEMA extra; CREATE TABLE extra.members (id int PRIMARY KEY)");

  const writer = new pgpkg.Client({ connectionString: h.pgUrl });
  await writer.connect();
  try {
    await writer.query("BEGIN");
    await writer.query("INSERT INTO members VALUES (1, true)");
    await writer.query("INSERT INTO items VALUES (1)");
    const blocked = reload(h);
    await waitFor(async () => {
      const rows = await pgQuery(
        harness,
        `select 1 from pg_locks where relation = 'members'::regclass
        and mode = 'ShareLock' and not granted`,
      );
      return rows.length === 1;
    }, "the reload to wait for the open write transaction");

    await pgQuery(h, "INSERT INTO items VALUES (2)");
    await drainEngine(h);
    expect(await streamKeys(items.streamUrl)).toEqual(["2"]);
    const refusal = await blocked;
    expect(refusal.status).toBe(503);
    expect(refusal.headers.get("retry-after")).toBe("1");
    await refusal.text();
    await writer.query("COMMIT");
  } finally {
    await writer.end();
  }

  const accepted = await reload(h);
  expect(accepted.status).toBe(200);
  expect(await accepted.json()).toEqual({ added: ["public.members"] });
  expect(await (await reload(h)).json()).toEqual({ added: [] });

  const catalog = await fetch(`${h.dsUrl}/meta/catalog?offset=-1`);
  const events = (await catalog.json()) as Array<{ t: string; table?: string; fence?: { lsn: number } }>;
  const admission = events.find((event) => event.t === "tableAdmitted" && event.table === "public.members");
  expect(admission?.fence?.lsn).toBeGreaterThan(0);
  const flushed = await pgQuery(h, "select pg_current_wal_flush_lsn() - '0/0'::pg_lsn as bytes");
  expect(BigInt(String(flushed[0]?.bytes))).toBeGreaterThanOrEqual(BigInt(admission!.fence!.lsn));

  const members = await createShape(h, { table: "members", where: { col: "active", op: "eq", value: true } });
  expect(await streamKeys(members.streamUrl)).toEqual(["1"]);
  const derived = await createShape(h, {
    table: "items",
    where: {
      col: "id",
      in: { table: "members", project: "id", where: { col: "active", op: "eq", value: true } },
    },
  });
  expect(await streamKeys(derived.streamUrl)).toEqual(["1"]);

  await pgQuery(
    h,
    "BEGIN; UPDATE members SET active = false WHERE id = 1; INSERT INTO members VALUES (2, true); INSERT INTO items VALUES (3); COMMIT",
  );
  await drainEngine(h);
  expect(await streamKeys(members.streamUrl)).toEqual(["2"]);
  expect(await streamKeys(derived.streamUrl)).toEqual(["2"]);
  expect(await streamKeys(items.streamUrl)).toEqual(["1", "2", "3"]);
  // A completed live admission is already tracked on the next boot. An ordinary writer on it
  // must not hold up readiness or its existing shape's restoration.
  const liveWriter = new pgpkg.Client({ connectionString: h.pgUrl });
  await liveWriter.connect();
  try {
    await liveWriter.query("BEGIN; INSERT INTO members VALUES (4, true)");
    await h.restartEngine();
    await liveWriter.query("COMMIT");
  } finally {
    await liveWriter.end();
  }
  await pgQuery(h, "INSERT INTO members VALUES (3, true)");
  await drainEngine(h);
  expect(await streamKeys(members.streamUrl)).toEqual(["2", "3", "4"]);
  expect((await foldStream(items.streamUrl)).size).toBe(3);
}, 120000);

it("restarts to rebuild counts after reload discovers a same-schema replacement", async () => {
  h = await bootHarness(schema, {
    engineEnv: { CIRCUITS_PG_TABLES: "public.*", CIRCUITS_DBSP_COUNTS: "items:id" },
  });
  await pgQuery(h, "INSERT INTO items VALUES (1)");
  const old = await createShape(h, { table: "items" });
  await pgQuery(h, "DROP TABLE items; CREATE TABLE items (id int PRIMARY KEY)");

  const reloading = reload(h).catch(() => undefined);
  expect((await h.waitForEngineExit(15000)).code).toBe(75);
  await reloading;
  await h.startEngine();
  expect((await fetch(`${h.engineUrl}/shapes/${old.shapeId}`)).status).toBe(404);
  // A replayed Relation message for the old OID can still take the resolve lock after boot.
  // Wait for replication to process that WAL before creating a shape on the replacement.
  await drainEngine(h);
  const replacement = await createShape(h, { table: "items" });
  expect(replacement.shapeId).not.toBe(old.shapeId);
  expect(await streamKeys(replacement.streamUrl)).toEqual([]);
  await pgQuery(h, "INSERT INTO items VALUES (2)");
  await drainEngine(h);
  expect(await streamKeys(replacement.streamUrl)).toEqual(["2"]);
}, 120000);

it("refuses a matching table outside the publication and allows it after publication membership is fixed", async () => {
  h = await bootHarness(schema, {
    engineEnv: { CIRCUITS_PG_TABLES: "public.*" },
    beforeEngine: async ({ pgUrl, slot }) => {
      const client = new pgpkg.Client({ connectionString: pgUrl });
      await client.connect();
      try {
        await client.query(`CREATE PUBLICATION ${slot}_pub FOR TABLE items, __el_sync`);
      } finally {
        await client.end();
      }
    },
  });
  await pgQuery(h, "CREATE TABLE members (id int PRIMARY KEY)");
  const refused = await reload(h);
  expect(refused.status).toBe(409);
  expect(await refused.text()).toContain("must publish all rows and changes");

  await pgQuery(h, `ALTER PUBLICATION ${h.slot}_pub ADD TABLE members`);
  expect(await (await reload(h)).json()).toEqual({ added: ["public.members"] });
  const shape = await createShape(h, { table: "members" });
  await pgQuery(h, "INSERT INTO members VALUES (1)");
  await drainEngine(h);
  expect(await streamKeys(shape.streamUrl)).toEqual(["1"]);

  // Explicit reload detects a same-schema replacement even before its first write. A custom
  // publication named the old relation by OID, so a replacement must pass admission again.
  await pgQuery(h, "DROP TABLE members; CREATE TABLE members (id int PRIMARY KEY)");
  const replaced = await reload(h);
  expect(replaced.status).toBe(409);
  await replaced.text();
  expect((await fetch(`${h.engineUrl}/shapes/${shape.shapeId}`)).status).toBe(404);
  await pgQuery(h, `ALTER PUBLICATION ${h.slot}_pub ADD TABLE members`);
  expect(await (await reload(h)).json()).toEqual({ added: ["public.members"] });
  const fresh = await createShape(h, { table: "members" });
  expect(fresh.shapeId).not.toBe(shape.shapeId);
  expect(await streamKeys(fresh.streamUrl)).toEqual([]);
}, 120000);
