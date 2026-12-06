export type VerifiedElectronPlatform = "darwin" | "linux" | "win32";
export type ElectronProcessType = "Browser" | "GPU" | "Other" | "Tab" | "Utility";
export type ElectronResourceState = "connected" | "idle";

const MEBIBYTE = 1_048_576;

export const ELECTRON_RUNTIME_EFFICIENCY_POLICY = Object.freeze({
  backgroundWorkOwnerFiles: Object.freeze([
    "src/features/kafka/application/session.ts",
    // Export owns finite read and artifact expiry deadlines, cleared on revocation or settlement.
    "src/features/kafka/application/record-export-service.ts",
    "src/features/kafka/application/finite-record-read.ts",
    "src/features/kafka/application/record-analysis-service.ts",
    // An explicit record reload owns one admission deadline, cleared on settlement.
    "src/features/kafka/application/record-locator-service.ts",
    "src/platform/node/record-export-artifacts.ts",
    "src/features/kafka/ui/use-record-export.ts",
    // Reviewed batches own only abortable delays between explicit writes.
    "src/features/kafka/application/record-batch-service.ts",
    // Two-minute review expiry closes idle isolated destination connections.
    "src/features/kafka/application/record-replay-service.ts",
    // Each explicit destination observation owns one deadline, cleared before owned cleanup.
    "src/features/kafka/application/repair-reconciliation-reader.ts",
    "src/features/kafka/application/trust-acquisition-lifecycle.ts",
    // Protected sampling owns one five-second deadline, cleared on settlement.
    "src/features/kafka/application/observation-record-sample.ts",
    // One opted-in host watch owns one finite next-capture timeout, cleared on revocation.
    "src/features/kafka/application/observation-watch.ts",
    "src/features/kafka/facade/facade-support.ts",
    "src/features/kafka/engine/engine.ts",
    // Each HTTP cleanup owns one diagnostic deadline; expiry retains the original lease.
    "src/features/kafka/engine/owned-http-request.ts",
    "src/features/kafka/engine/platformatic-latency.ts",
    // Finite reads own a deadline that is cleared when iteration ends.
    "src/features/kafka/engine/platformatic-consumer.ts",
    // Each explicit decode owns a worker deadline cleared on every settlement path.
    "src/features/kafka/engine/record-codec.ts",
    // Core NATS owns finite setup deadlines, cleared on every settlement path.
    "src/features/nats/engine/operation-wait.ts",
    // One live-record publication timer, cancelled before stop or replacement.
    "src/features/nats/application/record-buffer.ts",
    // One post-close focus frame, cancelled on replacement or unmount and scoped to its active grid.
    "src/features/nats/ui/SubscriptionWorkspace.tsx",
    "src/features/kafka/ui/LatencyWorkspace.tsx",
    // UI-only absolute cooldown/freshness deadlines; disposed on unmount.
    "src/features/kafka/ui/use-observed-health.ts",
    // At most two local sample-expiry deadlines; never scrape, cleared on replacement or unmount.
    "src/features/kafka/ui/use-external-metrics.ts",
    // One continuation-expiry deadline, cleared on replacement or unmount.
    "src/features/kafka/ui/use-read-continuation.ts",
    // One-shot snapshot freshness expiry, cleared on navigation or replacement.
    "src/features/kafka/ui/RelationshipsPage.tsx",
    "src/features/kafka/ui/OperationalPreferencesDialog.tsx",
    "src/features/kafka/ui/TrustRecipeManager.tsx",
    // One idle package-review deadline, cleared on replacement, installation or unmount.
    "src/features/kafka/ui/usePluginChanges.ts",
    // Mounted progress owns one elapsed-display timeout; hidden documents suspend it.
    "src/features/kafka/ui/PluginTransitionStatus.tsx",
    "src/features/kafka/ui/stream-monitor-observer.ts",
    "src/platform/electron/main/electron-profile-protection.ts",
    // Shared provider delivery owns a 30-second ACK deadline, cleared on ACK or close.
    "src/platform/electron/main/provider-delivery.ts",
    // Each SSE client owns one local-write deadline, cleared on completion or retirement.
    "src/platform/node/provider-sse-delivery.ts",
    // Browser sessions expire once; locking clears the deadline and provider admission.
    "src/platform/node/web-gateway.ts",
    // Bounded file selections expire once; completion and host lock clear the deadline.
    "src/platform/node/browser-plugin-files.ts",
    // Kernel lease acquisition has a finite subprocess deadline, cleared on exit.
    "src/platform/node/vault/passphrase-vault.ts",
    "src/platform/electron/main/electron-entry.ts",
    // At most eight review-expiry deadlines release cache pins; suspended while installing.
    "src/platform/node/plugins/package-candidates.ts",
    // Each admitted transition owns one stage watchdog; settlement clears it without releasing stalled work.
    "src/platform/node/plugins/transition.ts",
    // At most sixteen remote acquisition deadlines, cleared on cancellation or settlement.
    "src/platform/node/plugins/acquisition.ts",
    "plugins/eda/backend/eda-api-client.ts",
    "plugins/eda/backend/eda-agent-capture.ts",
    "plugins/nsp/backend/api-client.ts",
    "src/platform/node/ssh2-kafka-remote-session.ts",
    "src/platform/node/ssh2-kafka-remote-trust-adapter.ts",
  ]),
  cpuMedianPercent: Object.freeze({
    connected: 40,
    idle: 25,
  }),
  messageStress: Object.freeze({
    heapDeltaBytes: 96 * MEBIBYTE,
    messages: 10_000,
    sustainedMessages: 100_000,
  }),
  packageBytes: Object.freeze({
    darwin: 420_000_000,
    // Electron 43.9.1 measures 305.89 MB on Linux ARM64 after locale pruning.
    // Keep a bounded 310 MB limit; native x64 delivery still needs its own checks.
    linux: 310_000_000,
    win32: 360_000_000,
  }),
  processWorkingSetBytes: Object.freeze({
    Browser: 384 * MEBIBYTE,
    GPU: 256 * MEBIBYTE,
    Other: 192 * MEBIBYTE,
    Tab: 256 * MEBIBYTE,
    Utility: 192 * MEBIBYTE,
  }),
  startupMs: Object.freeze({
    cold: 10_000,
    warm: 5_000,
  }),
  totalWorkingSetBytes: 1_024 * MEBIBYTE,
});

export interface ElectronProcessEvidence {
  readonly cpuPercent: number;
  readonly processType: ElectronProcessType;
  readonly workingSetBytes: number;
}

export interface PackageEfficiencyEvidence {
  readonly artifactBytes: number;
  readonly localeFiles: readonly string[];
  readonly platform: VerifiedElectronPlatform;
  readonly removedLocaleBytes: number;
}

export interface StartupEfficiencyEvidence {
  readonly coldMs: number;
  readonly warmMs: number;
}

function finiteNonNegative(value: number, field: string): void {
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${field} must be finite and non-negative.`);
  }
}

export function median(values: readonly number[]): number {
  if (values.length === 0) {
    throw new RangeError("Median requires at least one sample.");
  }
  for (const [index, value] of values.entries()) {
    finiteNonNegative(value, `samples[${String(index)}]`);
  }
  const ordered = [...values].sort((left, right) => left - right);
  const middle = Math.floor(ordered.length / 2);
  const upper = ordered[middle];
  if (upper === undefined) {
    throw new RangeError("Median requires at least one sample.");
  }
  if (ordered.length % 2 === 1) {
    return upper;
  }
  const lower = ordered[middle - 1];
  if (lower === undefined) {
    throw new RangeError("Median requires at least one sample.");
  }
  return (lower + upper) / 2;
}

export function assertElectronProcessEvidence(
  state: ElectronResourceState,
  samples: readonly (readonly ElectronProcessEvidence[])[],
): void {
  if (samples.length === 0) {
    throw new Error(`Electron ${state} evidence requires at least one process sample.`);
  }
  const combinedCpuSamples: number[] = [];
  for (const [sampleIndex, sample] of samples.entries()) {
    if (sample.length === 0) {
      throw new Error(`Electron ${state} sample ${String(sampleIndex)} contains no processes.`);
    }
    let combinedCpu = 0;
    let combinedWorkingSet = 0;
    const observedProcessTypes = new Set<ElectronProcessType>();
    for (const process of sample) {
      finiteNonNegative(process.cpuPercent, `${process.processType}.cpuPercent`);
      finiteNonNegative(process.workingSetBytes, `${process.processType}.workingSetBytes`);
      const processBudget =
        ELECTRON_RUNTIME_EFFICIENCY_POLICY.processWorkingSetBytes[process.processType];
      if (process.workingSetBytes > processBudget) {
        throw new Error(
          `${process.processType} working set ${String(process.workingSetBytes)} exceeds ${String(processBudget)} bytes.`,
        );
      }
      combinedCpu += process.cpuPercent;
      combinedWorkingSet += process.workingSetBytes;
      observedProcessTypes.add(process.processType);
    }
    for (const requiredProcessType of ["Browser", "Tab", "GPU"] as const) {
      if (!observedProcessTypes.has(requiredProcessType)) {
        throw new Error(
          `Electron ${state} sample ${String(sampleIndex)} is missing required ${requiredProcessType} process evidence.`,
        );
      }
    }
    if (combinedWorkingSet > ELECTRON_RUNTIME_EFFICIENCY_POLICY.totalWorkingSetBytes) {
      throw new Error(
        `Combined working set ${String(combinedWorkingSet)} exceeds ${String(ELECTRON_RUNTIME_EFFICIENCY_POLICY.totalWorkingSetBytes)} bytes.`,
      );
    }
    combinedCpuSamples.push(combinedCpu);
  }
  const medianCpu = median(combinedCpuSamples);
  const cpuBudget = ELECTRON_RUNTIME_EFFICIENCY_POLICY.cpuMedianPercent[state];
  if (medianCpu > cpuBudget) {
    throw new Error(
      `${state} median combined CPU ${String(medianCpu)} exceeds ${String(cpuBudget)} percentage points.`,
    );
  }
}

export function assertStartupEvidence(evidence: StartupEfficiencyEvidence): void {
  for (const startupKind of ["cold", "warm"] as const) {
    const value = startupKind === "cold" ? evidence.coldMs : evidence.warmMs;
    finiteNonNegative(value, `${startupKind}Ms`);
    const budget = ELECTRON_RUNTIME_EFFICIENCY_POLICY.startupMs[startupKind];
    if (value > budget) {
      throw new Error(
        `${startupKind} startup ${String(value)} milliseconds exceeds ${String(budget)} milliseconds.`,
      );
    }
  }
}

const SUPPORTED_ELECTRON_LOCALES: Readonly<Record<VerifiedElectronPlatform, readonly string[]>> =
  Object.freeze({
    darwin: Object.freeze(["en.lproj", "en_GB.lproj"]),
    linux: Object.freeze(["en-GB.pak", "en-US.pak"]),
    win32: Object.freeze(["en-GB.pak", "en-US.pak"]),
  });

export function supportedElectronLocaleFiles(
  platform: VerifiedElectronPlatform,
): readonly string[] {
  return SUPPORTED_ELECTRON_LOCALES[platform];
}

export function assertPackageEfficiency(evidence: PackageEfficiencyEvidence): void {
  finiteNonNegative(evidence.artifactBytes, "artifactBytes");
  finiteNonNegative(evidence.removedLocaleBytes, "removedLocaleBytes");
  const packageBudget = ELECTRON_RUNTIME_EFFICIENCY_POLICY.packageBytes[evidence.platform];
  if (evidence.artifactBytes > packageBudget) {
    throw new Error(
      `Package size ${String(evidence.artifactBytes)} exceeds ${String(packageBudget)} bytes for ${evidence.platform}.`,
    );
  }
  const supported = new Set(supportedElectronLocaleFiles(evidence.platform));
  const unexpected = evidence.localeFiles.find((locale) => !supported.has(locale));
  if (unexpected !== undefined) {
    throw new Error(`Package contains unsupported Electron locale ${unexpected}.`);
  }
  if (evidence.localeFiles.length === 0) {
    throw new Error("Package contains no supported Electron locale resource.");
  }
}
