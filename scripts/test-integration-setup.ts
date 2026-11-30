import { aroundAll } from "bun:test";

import { startPostgresFixture } from "../packages/conformance/src/postgres-fixture";

// Each isolated file gets its own preload and PostgreSQL cluster. Keep the cluster alive through
// the file's teardown hooks, including cleanup that still needs the engine or its source database.
aroundAll(async (runSuite) => {
  const previousUrl = process.env.CIRCUITS_TEST_PG_URL;
  const postgres = startPostgresFixture();
  process.env.CIRCUITS_TEST_PG_URL = postgres.url;
  try {
    await runSuite();
  } finally {
    if (previousUrl === undefined) delete process.env.CIRCUITS_TEST_PG_URL;
    else process.env.CIRCUITS_TEST_PG_URL = previousUrl;
    postgres.stop();
  }
});
