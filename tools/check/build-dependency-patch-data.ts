// Exact-source security and compatibility corrections, not upstream releases.
// Retire only after unpatched upstream behavior passes the owned regressions; see
// dependency-maintenance.ts for the reviewed status and criteria. Original licenses remain intact.
export const BUILD_DEPENDENCY_PATCHES = [
  {
    name: "http-cache-semantics",
    version: "4.3.0",
    advisoryUrl: "https://github.com/advisories/GHSA-ch52-4w7c-c8xp",
    referenceUrl: "https://github.com/kornelski/http-cache-semantics/issues/56",
    registryUrl: "https://registry.npmjs.org/http-cache-semantics/-/http-cache-semantics-4.3.0.tgz",
    integrity:
      "sha512-M5t5LlJpS1UHMjvwRQVdFHvPISGeLAxNcrWuJkeGh0KxsqCHZ1O3NXZU/8x7cD0BDcGW8kapxMKTvwlqrNkHkA==",
    files: [
      {
        file: "index.js",
        originalSha256: "ede1cc404a492fa348eb9d97a3007a0d72aa717bd22cd86a56bd0824c19729ca",
        patchedSha256: "f4d19d77c3766285bb1dc1f6b7cab2b21939a51ed4ad58c38777f43e5d3210a2",
        replacements: [
          {
            before: "    evaluateRequest(req) {\n        this._assertRequestHasHeaders(req);",
            after:
              "    evaluateRequest(req) {\n        this._assertRequestHasHeaders(req);\n\n        // Never let max-stale or stale-while-revalidate revive an entry\n        // whose freshness was zeroed for cache safety. Revalidate instead.\n        if (!this.storable() || this.maxAge() <= 0) {\n            return this._evaluateRequestMissResult(req);\n        }",
          },
        ],
      },
    ],
  },
  {
    name: "node-gyp",
    version: "12.4.0",
    advisoryUrl: undefined,
    referenceUrl: "https://github.com/nodejs/node-gyp/blob/v12.4.0/lib/install.js",
    registryUrl: "https://registry.npmjs.org/node-gyp/-/node-gyp-12.4.0.tgz",
    integrity:
      "sha512-OMcPNvqTCFUnNaBlmdgq+lfNqY7gTiSmNRDjY3uAXRyudeKZEZxu3CLtjMQrx4zZxCX2b/mpNqTtwuCJgXhHkw==",
    files: [
      {
        file: "lib/install.js",
        originalSha256: "f0a0017fec48692a8eb8922b6eaff8d12f4a4eb1af4e42f23efa3e8797dff2c3",
        patchedSha256: "80fbc7eb3204804aed4058fb0ee15c5da4be9e57861405ad1b9117a753c1d609",
        replacements: [
          {
            before:
              "            await pipeline(\n              res.body,\n              // content checksum\n              new ShaSum((_, checksum) => {\n                const filename = path.basename(release.tarballUrl).trim()\n                contentShasums[filename] = checksum\n                log.verbose('content checksum', filename, checksum)\n              }),\n              tar.extract({\n                strip: 1,\n                cwd: tarExtractDir,\n                filter: isValid,\n                onwarn\n              })\n            )",
            after:
              "            // Tar 8 takes an input iterable instead of returning a writable stream.\n            const checksum = new ShaSum((_, checksum) => {\n              const filename = path.basename(release.tarballUrl).trim()\n              contentShasums[filename] = checksum\n              log.verbose('content checksum', filename, checksum)\n            })\n            await Promise.all([\n              pipeline(res.body, checksum),\n              tar.extract({\n                input: checksum,\n                strip: 1,\n                cwd: tarExtractDir,\n                filter: isValid,\n                onwarn\n              }).catch(error => {\n                checksum.destroy(error)\n                throw error\n              })\n            ])",
          },
        ],
      },
    ],
  },
] as const;
