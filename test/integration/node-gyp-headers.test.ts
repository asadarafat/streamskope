import { execFile } from "node:child_process";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { promisify } from "node:util";
import { gzipSync } from "node:zlib";

import { Header } from "tar";
import { expect, it } from "vitest";

import { applyBuildDependencyPatches } from "../../tools/check/build-dependency-patches";

const execute = promisify(execFile);
const require = createRequire(import.meta.url);
const version = "24.21.0";
const header = Buffer.from("// Independent downloaded header fixture.\n");
function archive(): Buffer {
  const entry = new Header({
    path: `node-v${version}/include/node/node.h`,
    type: "File",
    size: header.length,
    mode: 0o644,
  });
  entry.encode();
  return gzipSync(
    Buffer.concat([
      entry.block!,
      header,
      Buffer.alloc((512 - (header.length % 512)) % 512),
      Buffer.alloc(1024),
    ]),
  );
}

// Native Windows additionally downloads node.lib; this bounded probe qualifies the
// shared streaming header path on the Linux PR host, not Windows installer delivery.
it.runIf(process.platform === "linux").each(["valid", "checksum", "truncated"] as const)(
  "downloads headers through Node-gyp with Tar 8 and handles %s input",
  async (mode) => {
    await applyBuildDependencyPatches(process.cwd());
    const root = await mkdtemp(join(tmpdir(), "streamskope-node-gyp-"));
    const tar = archive();
    const body = mode === "truncated" ? tar.subarray(0, Math.floor(tar.length / 2)) : tar;
    const checksum =
      mode === "checksum" ? "0".repeat(64) : createHash("sha256").update(body).digest("hex");
    const requested: string[] = [];
    const server = createServer((request, response) => {
      requested.push(request.url ?? "");
      if (request.url === `/v${version}/node-v${version}-headers.tar.gz`) response.end(body);
      else if (request.url === `/v${version}/SHASUMS256.txt`)
        response.end(`${checksum}  node-v${version}-headers.tar.gz\n`);
      else response.writeHead(404).end();
    });
    try {
      await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
      const address = server.address();
      if (address === null || typeof address === "string")
        throw new Error("Missing fixture address.");
      const run = execute(
        process.execPath,
        [
          require.resolve("node-gyp/bin/node-gyp.js"),
          "install",
          `--target=${version}`,
          `--devdir=${root}`,
          `--dist-url=http://127.0.0.1:${address.port}`,
          "--fetch-retries=0",
        ],
        { timeout: 15_000, env: { ...process.env, NO_PROXY: "127.0.0.1" } },
      );
      if (mode === "valid") {
        await run;
        expect(await readFile(join(root, version, "include/node/node.h"))).toEqual(header);
        expect(await readFile(join(root, version, "installVersion"), "utf8")).toMatch(/^\d+\n?$/u);
        expect(requested).toContain(`/v${version}/SHASUMS256.txt`);
      } else {
        await expect(run).rejects.toMatchObject({
          killed: false,
          stderr: expect.stringMatching(
            mode === "checksum"
              ? /not match remote/u
              : /unexpected end|TAR_BAD_ARCHIVE|Z_BUF_ERROR/u,
          ) as unknown,
        });
        await expect(readFile(join(root, version, "installVersion"))).rejects.toThrow();
      }
      expect(requested).toContain(`/v${version}/node-v${version}-headers.tar.gz`);
    } finally {
      server.closeAllConnections();
      await new Promise<void>((resolve, reject) =>
        server.close((error) => (error ? reject(error) : resolve())),
      );
      await rm(root, { force: true, recursive: true });
    }
  },
);
