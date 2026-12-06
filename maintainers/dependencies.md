# Dependency maintenance

Dependency changes follow a protected PR and qualification path. Keep
exact versions and lockfiles together, inspect the upstream change, and retain
independent regressions for behavior StreamSkope relies on. Dependency updates
do not assign a product release version. Only the narrow routine tooling policy
below permits automatic merging after the ordinary GitHub CI gate passes.

## Review an update

1. Review the manifest and complete lockfile diff, including nested dependencies,
   license changes and runtime versus development classification.
2. Check the [mitigation inventory](../tools/check/dependency-maintenance.ts).
   A changed mitigated dependency needs deliberate review even when only its
   parent was upgraded. Do not edit hashes or reviewed versions merely to make
   the check pass.
3. For manually reviewed changes, install the selected dependency graph with
   `npm ci`, then run its focused regressions and the additional checks selected
   by the [impact matrix](qualification.md#choose-evidence-by-impact). A duplicate
   full local run is not mandatory for every PR. Security, performance, native
   and live behavior still need evidence when the dependency change affects them.
   Routine tooling PRs use the same complete GitHub CI and the classifier below.
4. Require the ordinary PR CI gate before merging. Changes affecting packaged
   dependencies also need the relevant native/package evidence before
   [release draft review](releases.md#review-and-publish-the-draft).

The root [dependency policy](../tools/check/dependencies.ts) checks exact direct
versions, lockfile agreement, registry integrity and reviewed licenses. Its
offline maintenance check requires one reviewed entry per active mitigation and
checks every matching root or nested lockfile instance. Review dates record when
evidence was assessed; they are not a claim that upstream status can never change.
This root-lock policy does not validate the separate promotional-media dependency
graph under `website/promo`.

### Qualify the dependency graph that changed

The fixture and promotional tooling have separate installation inputs. Passing
root checks alone does not qualify an update to either graph:

- **Kafka OAuth fixture:** rebuild the [OAuth image](../aio-kafka/images/oauth-service/Dockerfile)
  from its digest-pinned Python base and exact requirements, then run `pip check`
  inside that image. Exercise valid and invalid credentials against the running
  service and verify its RS256 token through its published JWKS, including the
  expected issuer, audience and expiry. Record the actual image ID and input
  hashes; tests against a previously running image do not validate changed pins.
- **Promotional media:** install the separate lock with
  `npm --prefix website/promo ci`, then exercise its native image processing and
  render a bounded sample with the installed renderer. Verify decoded frames,
  dimensions and duration. `npm run docs -- qualify` checks the documentation and
  existing media playback; it does not install or execute the promotional
  renderer. A sample render qualifies the changed tooling, not a new public video.

Record the tested platform and dependency versions, relevant audit findings and
any untested platforms. Keep disposable qualification outputs separate from
approved documentation assets.

## Automated proposals

[Dependabot configuration](../.github/dependabot.yml) checks **monthly** for routine
minor/patch updates and waits at least **seven days** after an upstream version
is published. Major upgrades are planned migrations; review them during release
planning and qualify coupled packages together. The version-update `allow` filter
does not suppress security updates that require a major version. Node typings
retain their explicit major-version ignore until the Node runtime is migrated.

| Dependency graph     | Routine proposal grouping                                                                                                      | Open version PR limit |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------ | --------------------- |
| Root npm             | Routine tooling, UI, browser tests, native packaging, production, coordinated Vitest, remaining build/development dependencies | 3                     |
| `website/promo` npm  | Promotional tooling together, separate from root npm                                                                           | 1                     |
| GitHub Actions       | Minor/patch workflow actions together                                                                                          | 1                     |
| `website` Python     | Documentation toolchain together                                                                                               | 1                     |
| OAuth fixture Python | Click, cffi and the image's other requirements together                                                                        | 1                     |
| EDA agent Go         | Agent modules; currently no third-party requirements                                                                           | 1                     |

Limits cap the number open simultaneously, not the number created per month.
Specific root families precede the build/lint catchall; a dependency belongs to
its first matching group. Vitest and coverage remain paired. Python graphs have
separate entries so a docs change does not pull in an OAuth image migration.
Grouping reduces proposals; it does not make a group safe to merge automatically.

The exact-source mitigations below remain excluded from routine groups, not
ignored. Changes to dependency overrides require manual review. A parent update can still change a mitigated
nested package, so the offline validator remains necessary. Groups apply only
to version updates; security proposals remain separate and prompt, outside the
monthly schedule and cooldown. See the
[Dependabot options](https://docs.github.com/en/code-security/reference/supply-chain-security/dependabot-options-reference).

Security-update proposals were verified enabled on 2026-10-09. That is a GitHub
repository setting, not a guarantee supplied by this file. Keep alerts and
security updates enabled; prioritize affected runtime code and active mitigations.
Security PRs use the same normal CI gate and only qualify for automatic merging
if their entire diff satisfies the routine policy. See
[GitHub's security-update configuration](https://docs.github.com/en/code-security/how-tos/secure-your-supply-chain/secure-your-dependencies/configure-security-updates).

## Routine tooling acceptance

The [classifier](../tools/check/dependabot.ts) is the executable allowlist:

| Direct development dependency | Accepted update                            |
| ----------------------------- | ------------------------------------------ |
| `@types/node`                 | Minor/patch within Node 24                 |
| `typescript-eslint`           | Patch within the currently installed minor |
| `prettier`                    | Patch within the currently installed minor |

Only root `package.json` and `package-lock.json` may change. Scripts, overrides,
runtime dependencies, other direct dependencies and manifest metadata must remain
identical. The complete lockfile is compared: existing TypeScript ESLint internal
packages may move by patch alongside their owner; existing `undici-types` may
move within its major alongside Node typings. All other locked packages remain
identical. New, removed or relocated packages, changed licenses/engines/install
scripts, registry changes, prereleases and unexpected transitive changes require
manual review. Exact registry URLs, SHA-512 integrity and development-only
classification remain required for the accepted entries. Being a `devDependency`
is insufficient: several UI, packaging and bundled application libraries use
that field too.

For an accepted **Dependabot-authored PR**, the classifier permits automatic
review and protected merge after all three ordinary GitHub lanes and the final
**CI** gate pass. The general policy already avoids mandatory duplicate full
local runs; this allowlist governs automation, not a separate qualification gate.
Policy, test, workflow, product-code and other dependency changes require manual
review. CI success does not claim a local soak, live EDA/NSP, native package or
release result. Manually reviewed changes and release preparation still require
the affected live, performance, security and native evidence.

The [maintenance workflow](../.github/workflows/dependabot.yml) runs after a
successful PR CI run. It uses trusted `main`, the built-in GitHub token and Node
built-ins; it never installs PR dependencies, executes PR code, or downloads PR
artifacts with write permission. It rechecks the PR author, repository, head,
current base, all three jobs plus the aggregate gate, and the active rules
requiring an up-to-date PR and the GitHub Actions **CI** check. It then classifies
the manifest and full lockfile and requests a normal squash merge tied to the
qualified head SHA. GitHub still enforces protection and unresolved reviews.

The automation merges only a ready, qualified head; it does not leave a pending
auto-merge approval on a PR whose contents could later change. Failures, stale
heads, behind branches and broader updates stay open. Refresh the next ready PR
and let its normal CI complete; do not repeatedly refresh the whole backlog.
The workflow log records its decision, and an automatic merge commit links its
CI run. API failures do not relax the policy. No additional npm commands, CI
lanes, personal token or GitHub App are needed.

Maintainers can inspect an existing CI run without merging (using an authenticated
`GH_TOKEN` supplied privately):

```sh
GITHUB_REPOSITORY=asadarafat/streamskope node tools/check/dependabot.ts --check CI_RUN_ID
```

The `--apply` mode is reserved for the trusted workflow. A manual/declined result
means normal review is required, not that the dependency is necessarily unsafe.
Existing PRs are evaluated on their next completed CI run; changing the schedule
does not itself qualify or merge them.

## Reviewed upstream updates and overrides

The dependency refresh on **2026-12-05** selects unmodified upstream
`node-forge@1.4.4`, `@nats-io/transport-node@3.5.0` and `global-agent@4.1.8`.
Their former local source corrections and the Forge advisory allowance are removed.
The independent [RSA regression](../test/integration/forge-security.test.ts),
[NATS socket/TLS regressions](../test/integration/nats-sdk-security.test.ts) and
[builder download regressions](../test/integration/packaging-download-security.test.ts)
remain acceptance gates for the upstream behavior. A closed issue alone does not
establish this acceptance.

| Former workaround                                | Replacement and retained evidence                                                                                                                                                                                                                                             |
| ------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Forge RSA backport                               | [Upstream fix, first released in 1.4.1](https://github.com/advisories/GHSA-2g46-22mc-6gwp); 1.4.4 includes later security fixes. Valid signatures and malformed nested DigestAlgorithm inputs are tested independently through the published library.                         |
| NATS pending-socket and TLS identity corrections | [Upstream 3.5.0](https://github.com/nats-io/nats.js/releases/tag/v3.5.0); public SDK and bundled-host probes retain pending INFO/TLS cleanup, fallback, DNS success and IP mismatch rejection.                                                                                |
| HTTPS proxy identity correction                  | [Upstream fix, first released in 4.1.4](https://github.com/gajus/global-agent/releases/tag/v4.1.4); the builder's downloader selects 4.1.8 through its scoped override. Consumer tests retain routing, bypass, explicit trust and wrong-host/untrusted certificate rejection. |
| Braces recursion mitigation                      | Braces is no longer present in the updated lint dependency graph. Its upstream issue is still open; removing the unused dependency does not claim that upstream fixed it.                                                                                                     |
| Handlebars override                              | Updated lint consumers already select 4.7.10. Their [AST/prototype regressions](../test/integration/handlebars-security.test.ts) remain; no override or advisory exemption is needed.                                                                                         |

### Qualified bundler selection

Vite **8.4.1** runs unmodified. The optional-plugin builder explicitly imports
Vite through native ESM: its TypeScript module otherwise runs as CommonJS under
`tsx`, and synchronous loading reproduced a failure in Vite's
`native:manifest-compatible` hook. The same build succeeds through ESM, consistent
with [Vite's ESM guidance](https://vite.dev/guide/troubleshooting.html#this-package-is-esm-only).
Keep this boundary when changing the build tooling; a successful renderer build
alone does not qualify the separately built plugin backends.

Plugin renderers also explicitly select production JSX transformation to match
their bundled production React runtime. A packaging process started by Vitest
inherits `NODE_ENV=test`; without this setting, the updated transformer emits
development JSX calls that fail when the packaged renderer mounts. Keep this
setting local to distributable plugin builds rather than mutating the caller's
environment or changing development-server behavior.

Qualification includes desktop and browser builds, both standalone plugins and
the existing [plugin distribution regressions](../test/integration/plugin-distribution.test.ts).
Those regressions rebuild real packages through `tsx`, load their CommonJS
backends outside the repository without `node_modules`, render their browser UI,
check the exact NSP workflow resource and exercise installation and hot update.
The build's output allowlist continues to reject undeclared files. No upstream
source correction, emitted manifest or audit exemption is needed for Vite.

### Documentation search

Zensical 0.1.5 provides a native search dialog, combobox/listbox relationships,
selection state, filter visibility and keyboard handling. The former adapter to
minified widget classes is removed. A small semantic stylesheet in the existing
navigation module corrects dimmed filter-heading contrast; it does not change
upstream names, selection or focus handling. Real-browser qualification continues to check
keyboard selection, focus wrapping and restoration, Escape, filter toggling,
zero results and WCAG findings in both themes and desktop/mobile layouts. Static
fixture tests for the retired adapter do not substitute for this browser evidence.
Screenshot images now have ordinary source URLs, preserving no-JavaScript loading
without separate relative URLs inside raw `noscript` markup.

### Native packaging dependency selection

Exact npm overrides select patched archive, glob and minimatch implementations
where packaging consumers still request older releases. The root `tar` pin also
controls nested copies. The builder's `@electron/get` keeps its supported
major and its reviewed proxy/cache dependencies, preserving download, timeout,
retry and cache contracts. Overrides do not grant npm-audit exemptions.

Review override changes through the complete lockfile, dependency/license checks,
actual downloader regressions and native package inspection/launch. Keep the
Linux, Windows and macOS package checks: successful Node tests do not establish
all platform-specific installer behavior. Remove an override when its consumers
accept the required patched version and the same behavior checks pass without it.

Electron 43.9.1's locale-pruned Linux ARM64 bundle measures 305.89 MB, including
17.28 MB of application ASAR data. The Linux package limit is now 310 MB; runtime
memory/CPU limits and other platform package limits are unchanged. This measured
source-host bundle is not evidence of published x64, Windows or macOS installers.

Legacy packaging helpers can still have advisory findings below the existing
high-severity gate. Report the complete audit results and the affected dependency
paths. On 2026-12-05, the root audit reports eight moderate package findings,
all inherited from `electron-winstaller → temp → rimraf → glob@7.2.3`.
Its callback API cannot accept the current fixed Glob release through an override;
retaining these findings avoids breaking Windows packaging. The promotional
lockfile reports zero findings. Do not describe the root graph as vulnerability-free or suppress a new finding
merely because it is development-only.

## Active mitigations

The [maintenance inventory](../tools/check/dependency-maintenance.ts) records the
two exact-source corrections, owned by **@asadarafat** and reviewed on
**2026-12-05**.

| Package                      | Scope                        | Reason and acceptance                                                                                                                                                                                                                                                                                                                                                                                                                           |
| ---------------------------- | ---------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `http-cache-semantics@4.3.0` | Development/native packaging | Upstream [disputes the advisory](https://github.com/kornelski/http-cache-semantics/issues/56). The unmodified release does not meet the project's stricter cache policy; the [source correction](../tools/check/build-dependency-patch-data.ts) and [independent cache regressions](../test/unit/build-dependency-patches.test.ts) remain.                                                                                                      |
| `node-gyp@12.4.0`            | Development/native packaging | Tar 8 fixes archive vulnerabilities but replaces writable extraction with iterable input. The [compatibility correction](../tools/check/build-dependency-patch-data.ts) adapts Node-gyp’s header download, preserving checksum verification and extraction failure propagation. [Header-download regressions](../test/integration/node-gyp-headers.test.ts) exercise success, checksum rejection and truncation. No advisory allowance applies. |

The cache correction prevents stale reuse when the policy forbids storage or reduces
freshness to zero, including cookie, no-cache, no-store and private responses.
Positive-lifetime public responses retain permitted stale reuse. Retiring this
correction requires passing the same behavior checks or an explicit policy review.

`dev`, `build`, `check` and native `package` verify the exact package identity,
registry integrity, development classification, consumer resolution and complete
source hashes. Unknown source or an unlisted consumer copy fails verification.
The audit accepts only the reviewed advisory after checking all affected copies;
new high/critical findings, malformed reports and audit-service failures fail CI.

## Retire a mitigation

Use an unpatched official candidate in a disposable checkout and preserve its
version, integrity and actual test results. A closed issue or newer version is
not acceptance evidence. Require the relevant existing behavior before removing
the mitigation:

- **Cache policy:** refuse stale revival of cookie, no-cache, no-store and private
  entries while retaining permitted public stale reuse.
- **Node-gyp compatibility:** download and extract headers using the selected Tar
  API, verify their checksum, reject truncated input and clean up failed installs
  without hanging. Require an unmodified upstream consumer before removing the
  compatibility correction.

Upgrade all affected direct and transitive copies together. Remove the retired
patch data, application hooks, maintenance entry and any corresponding audit
exception in the same reviewed change; retain other active mitigations and their
audit checks. Remove that package from the routine-group exclusions once its
special handling is gone. Keep the independent behavior regressions, adapting
them to test the upstream implementation without requiring obsolete patch bytes.
Run full qualification and relevant package checks before claiming retirement.
