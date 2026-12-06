import { spawnSync } from "node:child_process";
import { createRequire } from "node:module";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { join, resolve } from "node:path";

import { build } from "vite";
import { afterEach, expect, it } from "vitest";

const root = process.cwd();
const temporary: string[] = [];
interface ProbeResult {
  readonly results: readonly {
    readonly mode: string;
    readonly boundedFailure: boolean;
    readonly fallbackConfirmed: boolean;
    readonly socketCleanupConfirmed: boolean;
    readonly activeBeforeFixtureTeardown: number;
    readonly teardownFailures: readonly string[];
  }[];
  readonly unhandledRejections: readonly string[];
}
interface TlsProbeResult {
  readonly results: readonly {
    readonly mode: "dns-match" | "ip-mismatch";
    readonly connected: boolean;
    readonly hostnameRejected: boolean;
    readonly identityConfirmed: boolean;
    readonly peerCleanupConfirmed: boolean;
    readonly pings: number;
    readonly teardownFailures: readonly string[];
  }[];
  readonly unhandledRejections: readonly string[];
}

afterEach(async () => {
  await Promise.all(
    temporary.splice(0).map((directory) => rm(directory, { recursive: true, force: true })),
  );
});
function executeProbe<Result>(filename: string, sdk: string, cases?: readonly string[]): Result {
  const execution = spawnSync(
    process.execPath,
    [
      resolve(root, "test/support", filename),
      sdk,
      ...(cases === undefined ? [] : [JSON.stringify(cases)]),
    ],
    {
      encoding: "utf8",
      timeout: 25_000,
      env: { ...process.env, NODE_PATH: resolve(root, "node_modules") },
    },
  );
  expect(execution.status, execution.stderr).toBe(0);
  return JSON.parse(execution.stdout) as Result;
}
function probe(sdk: string, cases?: readonly string[]): ProbeResult {
  return executeProbe("nats-sdk-socket-probe.mjs", sdk, cases);
}
function tlsProbe(sdk: string): TlsProbeResult {
  return executeProbe("nats-sdk-tls-probe.mjs", sdk);
}
function verifyTlsIdentity(proof: TlsProbeResult): void {
  expect(proof.results).toHaveLength(2);
  expect(proof.results.find((item) => item.mode === "dns-match")).toMatchObject({
    connected: true,
    identityConfirmed: true,
  });
  expect(proof.results.find((item) => item.mode === "ip-mismatch")).toMatchObject({
    connected: false,
    hostnameRejected: true,
    identityConfirmed: true,
    pings: 0,
  });
  expect(
    proof.results.every((item) => item.peerCleanupConfirmed && item.teardownFailures.length === 0),
  ).toBe(true);
  expect(proof.unhandledRejections).toEqual([]);
}

it("owns pending upstream SDK sockets, preserves fallback and enforces TLS identity", () => {
  const sdk = createRequire(import.meta.url).resolve("@nats-io/transport-node");
  const result = probe(sdk);
  expect(result.results).toHaveLength(6);
  expect(
    result.results.every(
      (item) =>
        item.boundedFailure && item.socketCleanupConfirmed && item.teardownFailures.length === 0,
    ),
  ).toBe(true);
  expect(result.unhandledRejections).toEqual([]);
  expect(probe(sdk, ["fallback"]).results[0]).toMatchObject({
    fallbackConfirmed: true,
    socketCleanupConfirmed: true,
    teardownFailures: [],
  });
  verifyTlsIdentity(tlsProbe(sdk));
}, 60_000);

it("verifies a real Node bundle consumes the unmodified upstream SDK", async () => {
  await mkdir(join(root, ".artifacts"), { recursive: true });
  const directory = await mkdtemp(join(root, ".artifacts/nats-bundle-probe-"));
  temporary.push(directory);
  const entry = join(directory, "entry.ts");
  await writeFile(entry, 'export { connect } from "@nats-io/transport-node";\n');
  await build({
    configFile: false,
    root,
    logLevel: "silent",
    build: {
      ssr: true,
      outDir: directory,
      emptyOutDir: false,
      minify: "esbuild",
      rollupOptions: {
        input: entry,
        output: { format: "cjs", entryFileNames: "probe.cjs", codeSplitting: false },
      },
    },
    ssr: { noExternal: true },
  });
  const result = probe(join(directory, "probe.cjs"), ["silent", "tls-upgrade", "fallback"]);
  expect(
    result.results.every(
      (item) =>
        (item.mode === "fallback" ? item.fallbackConfirmed : item.boundedFailure) &&
        item.socketCleanupConfirmed &&
        item.teardownFailures.length === 0,
    ),
  ).toBe(true);
  expect(result.unhandledRejections).toEqual([]);
  verifyTlsIdentity(tlsProbe(join(directory, "probe.cjs")));
}, 30_000);
