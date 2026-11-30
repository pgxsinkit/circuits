import { spawnSync } from "node:child_process";

import { requirePostgres19, validationEnvironment } from "./validation-env";

// Every owned test belongs to one lane. New files start in integration until explicitly listed here.
const unitFiles = new Set([
  "packages/client/src/subset.test.ts",
  "packages/client/src/tables.test.ts",
  "packages/conformance/src/harness-mechanics.test.ts",
  "packages/ds-rust/src/binary.test.ts",
  "packages/protocol/src/protocol.test.ts",
]);
const [lane = "all", ...arguments_] = process.argv.slice(2);
if (!["unit", "integration", "all"].includes(lane)) {
  throw new Error(`Unknown test lane ${lane}`);
}
// Paths filter the selected lane. Pass native test flags after --, for example -- -t retention.
const separator = arguments_.indexOf("--");
const filters = separator === -1 ? arguments_ : arguments_.slice(0, separator);
const flags = separator === -1 ? [] : arguments_.slice(separator + 1);
const testPattern = "*.{test,spec}.{js,jsx,ts,tsx,mjs,cjs,mts,cts}";
// Skip build trees and scratch before walking, and retain root-level and future app/script tests.
const files = [testPattern, `!(node_modules|target|tmp|.git|.claude)/**/${testPattern}`]
  .flatMap((pattern) => [...new Bun.Glob(pattern).scanSync({ onlyFiles: true })])
  .filter((path) => !path.startsWith("apps/durable-streams/"))
  .filter((path) => !path.split("/").includes("node_modules"))
  .filter((path) => filters.length === 0 || filters.some((filter) => path.includes(filter.replace(/^\.\//, ""))))
  .sort();
const environment = validationEnvironment();
// The current canary's isolated workers need the timeout on the command line.
const testCommand = [
  process.execPath,
  "test",
  "--no-script",
  "--timeout=60000",
  "--parallel=4",
  "--no-orphans",
  ...flags,
];

function run(command: string[]): void {
  const result = spawnSync(command[0]!, command.slice(1), { stdio: "inherit", env: environment });
  if (result.error) throw result.error;
  if (result.status !== 0) process.exit(result.status ?? 1);
}

const selectedUnit = files.filter((file) => unitFiles.has(file));
const selectedIntegration = files.filter((file) => !unitFiles.has(file));
if (
  (lane === "unit" && selectedUnit.length === 0) ||
  (lane === "integration" && selectedIntegration.length === 0) ||
  files.length === 0
) {
  throw new Error(`No ${lane} tests match ${filters.join(" ")}`);
}

// Build once before starting workers. Separate Cargo invocations preserve each binary's feature set.
run(["cargo", "build", "--locked", "-p", "durable-streams"]);
if (lane !== "unit" && selectedIntegration.length > 0) {
  requirePostgres19(environment);
  run(["cargo", "build", "--locked", "-p", "circuits-engine"]);
  environment.CIRCUITS_ENGINE_PREBUILT = "1";
}
if (lane !== "integration" && selectedUnit.length > 0) {
  run([...testCommand, ...selectedUnit.map((file) => `./${file}`)]);
}
if (lane !== "unit" && selectedIntegration.length > 0) {
  run([
    ...testCommand,
    "--preload",
    "./scripts/test-integration-setup.ts",
    ...selectedIntegration.map((file) => `./${file}`),
  ]);
}
