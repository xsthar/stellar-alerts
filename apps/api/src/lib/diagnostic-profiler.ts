/**
 * WorkerDiagnosticProfiler (#1183)
 *
 * Continuous, low-overhead heap telemetry and on-demand diagnostic capture for
 * long-running ingestion/dispatch workers. Samples `v8.getHeapStatistics()`
 * every minute, fits a linear regression over the rolling 15-minute post-GC
 * window and, when a sustained monotonic growth trend is detected, captures a
 * throttled `.heapsnapshot` / `.cpuprofile` artifact through the built-in
 * `inspector` module before Linux OOMKiller (`exit 137`) can destroy all
 * forensic state.
 *
 * Disk usage is strictly bounded: captures share a cooldown window, existing
 * profiles are evicted oldest-first to stay under `maxDiskBytes`, and a free
 * space guard refuses to write when the volume is nearly full.
 */
import fs from 'node:fs/promises';
import inspector from 'node:inspector';
import os from 'node:os';
import path from 'node:path';
import v8 from 'node:v8';
import { createLogger } from './logger';

const log = createLogger({ module: 'WorkerDiagnosticProfiler' });

export type DiagnosticProfileKind = 'heap' | 'cpu';

export interface HeapSample {
  timestamp: number;
  heapUsedBytes: number;
  heapTotalBytes: number;
  rssBytes: number;
  /** True when the sample was taken after an explicit GC pass. */
  postGc: boolean;
}

export interface LeakSlopeAnalysis {
  sampleCount: number;
  windowMinutes: number;
  slopeBytesPerHour: number;
  rSquared: number;
  /** Fraction of consecutive samples that increased (1 = strictly monotonic). */
  monotonicRatio: number;
  firstHeapBytes: number;
  lastHeapBytes: number;
  isLeaking: boolean;
}

export interface LeakDetectionOptions {
  windowMs?: number;
  minSamples?: number;
  /** Minimum positive slope (bytes/hour) that counts as sustained growth. */
  minGrowthBytesPerHour?: number;
  /** Minimum fraction of increasing consecutive deltas required. */
  minMonotonicRatio?: number;
}

export interface CapturedProfile {
  captured: true;
  kind: DiagnosticProfileKind;
  file: string;
  bytes: number;
  reason: string;
  capturedAt: number;
}

export interface CaptureSkipped {
  captured: false;
  kind: DiagnosticProfileKind;
  reason: 'cooldown' | 'disk_budget' | 'disk_space' | 'in_progress' | 'disabled';
  detail: string;
  nextAllowedAt?: number;
}

export type CaptureResult = CapturedProfile | CaptureSkipped;

export interface InspectorSessionLike {
  connect(): void;
  disconnect(): void;
  post(
    method: string,
    params?: Record<string, unknown>,
    callback?: (err: Error | null, result?: any) => void,
  ): void;
  on(event: string, listener: (message: any) => void): void;
}

export interface DiagnosticProfilerOptions {
  workerName: string;
  /** Interval between heap samples. Default: 60s (overhead is one v8 stats call). */
  sampleIntervalMs?: number;
  /** Rolling analysis window. Default: 15 minutes. */
  windowMs?: number;
  /** Minimum time between profile captures. Default: 15 minutes. */
  cooldownMs?: number;
  /** CPU profile capture duration. Default: 1000ms. */
  cpuProfileDurationMs?: number;
  /** Hard cap for all diagnostic files in `profileDir`. Default: 256 MiB. */
  maxDiskBytes?: number;
  /** Refuse to write when the volume has less free space than this. Default: 128 MiB. */
  minFreeDiskBytes?: number;
  profileDir?: string;
  minSamples?: number;
  minGrowthBytesPerHour?: number;
  minMonotonicRatio?: number;
  /** Automatically capture a profile when a leak trend is first detected. */
  autoCaptureOnLeak?: boolean;
  heapSampler?: () => HeapSample;
  now?: () => number;
  sessionFactory?: () => InspectorSessionLike;
  onLeakWarning?: (analysis: LeakSlopeAnalysis, profiler: WorkerDiagnosticProfiler) => void;
}

export interface ProfilerStatus {
  workerName: string;
  running: boolean;
  sampleCount: number;
  latestSample: HeapSample | null;
  analysis: LeakSlopeAnalysis | null;
  lastWarning: { analysis: LeakSlopeAnalysis; detectedAt: number } | null;
  lastCapture: CapturedProfile | null;
  totalDiskBytes: number;
  maxDiskBytes: number;
  cooldownRemainingMs: number;
}

const DEFAULT_SAMPLE_INTERVAL_MS = 60_000;
const DEFAULT_WINDOW_MS = 15 * 60_000;
const DEFAULT_COOLDOWN_MS = 15 * 60_000;
const DEFAULT_CPU_PROFILE_DURATION_MS = 1_000;
const DEFAULT_MAX_DISK_BYTES = 256 * 1024 * 1024;
const DEFAULT_MIN_FREE_DISK_BYTES = 128 * 1024 * 1024;
const DEFAULT_MIN_GROWTH_BYTES_PER_HOUR = 1024 * 1024; // 1 MiB/hour
const DEFAULT_MIN_MONOTONIC_RATIO = 0.7;

/**
 * Least-squares linear regression over (x, y) points.
 * Returns slope in y-units per x-unit, intercept and coefficient of determination.
 */
export function linearRegression(
  points: ReadonlyArray<{ x: number; y: number }>,
): { slope: number; intercept: number; rSquared: number } {
  if (points.length < 2) {
    return { slope: 0, intercept: points[0]?.y ?? 0, rSquared: 0 };
  }

  const n = points.length;
  let sumX = 0;
  let sumY = 0;
  let sumXY = 0;
  let sumXX = 0;
  let sumYY = 0;

  for (const { x, y } of points) {
    sumX += x;
    sumY += y;
    sumXY += x * y;
    sumXX += x * x;
    sumYY += y * y;
  }

  const denominator = n * sumXX - sumX * sumX;
  if (denominator === 0) {
    return { slope: 0, intercept: sumY / n, rSquared: 0 };
  }

  const slope = (n * sumXY - sumX * sumY) / denominator;
  const intercept = (sumY - slope * sumX) / n;

  const meanY = sumY / n;
  let ssTot = 0;
  let ssRes = 0;
  for (const { x, y } of points) {
    const predicted = slope * x + intercept;
    ssRes += (y - predicted) ** 2;
    ssTot += (y - meanY) ** 2;
  }
  const rSquared = ssTot === 0 ? (ssRes === 0 ? 1 : 0) : Math.max(0, 1 - ssRes / ssTot);

  return { slope, intercept, rSquared };
}

/**
 * Analyses the heap time-series inside the rolling window and decides whether
 * the memory profile looks like a sustained leak (positive slope with mostly
 * monotonic growth) rather than normal sawtooth GC behaviour.
 */
export function analyzeHeapTrend(
  samples: ReadonlyArray<HeapSample>,
  options: LeakDetectionOptions = {},
): LeakSlopeAnalysis {
  const windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
  const minSamples = options.minSamples ?? 3;
  const minGrowthBytesPerHour =
    options.minGrowthBytesPerHour ?? DEFAULT_MIN_GROWTH_BYTES_PER_HOUR;
  const minMonotonicRatio = options.minMonotonicRatio ?? DEFAULT_MIN_MONOTONIC_RATIO;

  const sorted = [...samples].sort((a, b) => a.timestamp - b.timestamp);
  const latestTimestamp = sorted[sorted.length - 1]?.timestamp ?? 0;
  const windowed = sorted.filter(
    (sample) => sample.timestamp >= latestTimestamp - windowMs && sample.timestamp <= latestTimestamp,
  );

  if (windowed.length === 0) {
    return {
      sampleCount: 0,
      windowMinutes: windowMs / 60_000,
      slopeBytesPerHour: 0,
      rSquared: 0,
      monotonicRatio: 0,
      firstHeapBytes: 0,
      lastHeapBytes: 0,
      isLeaking: false,
    };
  }

  const windowMinutes =
    windowed.length > 1
      ? (windowed[windowed.length - 1].timestamp - windowed[0].timestamp) / 60_000
      : windowMs / 60_000;

  // x is hours since the first sample so the slope is directly bytes/hour.
  const origin = windowed[0].timestamp;
  const points = windowed.map((sample) => ({
    x: (sample.timestamp - origin) / 3_600_000,
    y: sample.heapUsedBytes,
  }));

  const regression = linearRegression(points);

  let increasing = 0;
  let comparable = 0;
  for (let i = 1; i < windowed.length; i += 1) {
    const delta = windowed[i].heapUsedBytes - windowed[i - 1].heapUsedBytes;
    if (delta !== 0) {
      comparable += 1;
      if (delta > 0) increasing += 1;
    }
  }
  const monotonicRatio = comparable === 0 ? 0 : increasing / comparable;

  const firstHeapBytes = windowed[0].heapUsedBytes;
  const lastHeapBytes = windowed[windowed.length - 1].heapUsedBytes;
  const hasEnoughSamples = windowed.length >= minSamples;
  const grewOverall = lastHeapBytes > firstHeapBytes;
  const isLeaking =
    hasEnoughSamples &&
    regression.slope >= minGrowthBytesPerHour &&
    monotonicRatio >= minMonotonicRatio &&
    grewOverall;

  return {
    sampleCount: windowed.length,
    windowMinutes: Math.round(windowMinutes * 100) / 100,
    slopeBytesPerHour: regression.slope,
    rSquared: regression.rSquared,
    monotonicRatio,
    firstHeapBytes,
    lastHeapBytes,
    isLeaking,
  };
}

/**
 * Default sampler. Forces a GC pass first when Node was started with
 * `--expose-gc` (and `global.gc` exists) so the trend reflects live heap,
 * not uncollected garbage. If GC is unavailable the raw heap statistic is used.
 */
export function defaultHeapSampler(now: () => number = Date.now): HeapSample {
  let postGc = false;
  const gc = (globalThis as { gc?: () => void }).gc;
  if (typeof gc === 'function') {
    try {
      gc();
      postGc = true;
    } catch {
      postGc = false;
    }
  }
  const stats = v8.getHeapStatistics();
  const memory = process.memoryUsage();
  return {
    timestamp: now(),
    heapUsedBytes: stats.used_heap_size,
    heapTotalBytes: stats.total_heap_size,
    rssBytes: memory.rss,
    postGc,
  };
}

function defaultSessionFactory(): InspectorSessionLike {
  return new inspector.Session() as unknown as InspectorSessionLike;
}

function postAsync(
  session: InspectorSessionLike,
  method: string,
  params: Record<string, unknown> = {},
): Promise<any> {
  return new Promise((resolve, reject) => {
    session.post(method, params, (err, result) => {
      if (err) reject(err);
      else resolve(result);
    });
  });
}

function sanitizeFileSegment(value: string): string {
  return value.replace(/[^a-zA-Z0-9_-]+/g, '-').replace(/^-+|-+$/g, '') || 'worker';
}

export class WorkerDiagnosticProfiler {
  readonly workerName: string;
  private readonly sampleIntervalMs: number;
  private readonly windowMs: number;
  private readonly cooldownMs: number;
  private readonly cpuProfileDurationMs: number;
  private readonly maxDiskBytes: number;
  private readonly minFreeDiskBytes: number;
  private readonly profileDir: string;
  private readonly minSamples: number;
  private readonly minGrowthBytesPerHour: number;
  private readonly minMonotonicRatio: number;
  private readonly autoCaptureOnLeak: boolean;
  private readonly heapSampler: () => HeapSample;
  private readonly now: () => number;
  private readonly sessionFactory: () => InspectorSessionLike;
  private readonly onLeakWarning?: (analysis: LeakSlopeAnalysis, profiler: WorkerDiagnosticProfiler) => void;

  private samples: HeapSample[] = [];
  private timer: ReturnType<typeof setInterval> | null = null;
  private running = false;
  private capturing = false;
  private lastCapture: CapturedProfile | null = null;
  private lastCaptureAt = 0;
  private lastWarning: { analysis: LeakSlopeAnalysis; detectedAt: number } | null = null;

  constructor(options: DiagnosticProfilerOptions) {
    if (!options.workerName) throw new Error('workerName is required');
    this.workerName = options.workerName;
    this.sampleIntervalMs = options.sampleIntervalMs ?? DEFAULT_SAMPLE_INTERVAL_MS;
    this.windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
    this.cooldownMs = options.cooldownMs ?? DEFAULT_COOLDOWN_MS;
    this.cpuProfileDurationMs = options.cpuProfileDurationMs ?? DEFAULT_CPU_PROFILE_DURATION_MS;
    this.maxDiskBytes = options.maxDiskBytes ?? DEFAULT_MAX_DISK_BYTES;
    this.minFreeDiskBytes = options.minFreeDiskBytes ?? DEFAULT_MIN_FREE_DISK_BYTES;
    this.profileDir =
      options.profileDir ??
      process.env.DIAGNOSTIC_PROFILE_DIR ??
      path.join(os.tmpdir(), 'stellar-alerts-diagnostics');
    this.minSamples = options.minSamples ?? 3;
    this.minGrowthBytesPerHour =
      options.minGrowthBytesPerHour ?? DEFAULT_MIN_GROWTH_BYTES_PER_HOUR;
    this.minMonotonicRatio = options.minMonotonicRatio ?? DEFAULT_MIN_MONOTONIC_RATIO;
    this.autoCaptureOnLeak = options.autoCaptureOnLeak ?? true;
    this.now = options.now ?? Date.now;
    this.heapSampler = options.heapSampler ?? (() => defaultHeapSampler(this.now));
    this.sessionFactory = options.sessionFactory ?? defaultSessionFactory;
    this.onLeakWarning = options.onLeakWarning;
  }

  /** Starts periodic sampling. Safe to call more than once. */
  start(): void {
    if (this.running) return;
    this.running = true;
    this.sampleNow();
    this.timer = setInterval(() => {
      void this.sampleAndEvaluate();
    }, this.sampleIntervalMs);
    if (typeof this.timer.unref === 'function') this.timer.unref();
    log.info(
      { workerName: this.workerName, sampleIntervalMs: this.sampleIntervalMs, windowMs: this.windowMs },
      'Diagnostic profiler started',
    );
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
    this.running = false;
  }

  isRunning(): boolean {
    return this.running;
  }

  /** Records a sample immediately and returns the latest trend analysis. */
  sampleNow(): HeapSample {
    const sample = this.heapSampler();
    this.samples.push(sample);
    const cutoff = sample.timestamp - this.windowMs;
    // Keep one sample before the cutoff so the rolling window does not go empty.
    while (this.samples.length > 2 && this.samples[0].timestamp < cutoff) {
      this.samples.shift();
    }
    return sample;
  }

  /** Takes a sample, evaluates the leak slope and triggers an alert/capture. */
  async sampleAndEvaluate(): Promise<LeakSlopeAnalysis> {
    this.sampleNow();
    const analysis = this.analyze();

    if (analysis.isLeaking) {
      const now = this.now();
      const sinceWarning = this.lastWarning ? now - this.lastWarning.detectedAt : Number.POSITIVE_INFINITY;
      if (sinceWarning >= this.cooldownMs) {
        this.lastWarning = { analysis, detectedAt: now };
        log.warn(
          {
            workerName: this.workerName,
            slopeBytesPerHour: Math.round(analysis.slopeBytesPerHour),
            monotonicRatio: Number(analysis.monotonicRatio.toFixed(2)),
            rSquared: Number(analysis.rSquared.toFixed(2)),
            sampleCount: analysis.sampleCount,
          },
          'Sustained post-GC heap growth detected (possible memory leak)',
        );
        this.onLeakWarning?.(analysis, this);
        if (this.autoCaptureOnLeak) {
          await this.captureProfile('heap', 'leak-detected').catch((err) => {
            log.error(
              { err: err instanceof Error ? err.message : String(err) },
              'Automatic heap snapshot capture failed',
            );
          });
        }
      }
    }

    return analysis;
  }

  analyze(): LeakSlopeAnalysis {
    return analyzeHeapTrend(this.samples, {
      windowMs: this.windowMs,
      minSamples: this.minSamples,
      minGrowthBytesPerHour: this.minGrowthBytesPerHour,
      minMonotonicRatio: this.minMonotonicRatio,
    });
  }

  getStatus(): ProfilerStatus {
    const now = this.now();
    const cooldownRemainingMs =
      this.lastCaptureAt > 0 ? Math.max(0, this.cooldownMs - (now - this.lastCaptureAt)) : 0;
    return {
      workerName: this.workerName,
      running: this.running,
      sampleCount: this.samples.length,
      latestSample: this.samples[this.samples.length - 1] ?? null,
      analysis: this.samples.length > 0 ? this.analyze() : null,
      lastWarning: this.lastWarning,
      lastCapture: this.lastCapture,
      totalDiskBytes: this.lastKnownDiskBytes,
      maxDiskBytes: this.maxDiskBytes,
      cooldownRemainingMs,
    };
  }

  private lastKnownDiskBytes = 0;

  /**
   * Captures a heap snapshot or CPU profile through `inspector.Session`.
   * Enforces cooldown, disk budget and free-space guards. Never throws for a
   * throttled/skipped capture; only real I/O or inspector failures reject.
   */
  async captureProfile(kind: DiagnosticProfileKind, reason = 'on-demand'): Promise<CaptureResult> {
    const now = this.now();
    if (this.capturing) {
      return {
        captured: false,
        kind,
        reason: 'in_progress',
        detail: 'Another profile capture is already running',
      };
    }
    if (this.lastCaptureAt > 0 && now - this.lastCaptureAt < this.cooldownMs) {
      return {
        captured: false,
        kind,
        reason: 'cooldown',
        detail: `Capture cooldown active; ${Math.ceil((this.cooldownMs - (now - this.lastCaptureAt)) / 1000)}s remaining`,
        nextAllowedAt: this.lastCaptureAt + this.cooldownMs,
      };
    }

    this.capturing = true;
    try {
      await fs.mkdir(this.profileDir, { recursive: true, mode: 0o700 });

      const existing = await this.listProfiles();
      this.lastKnownDiskBytes = existing.reduce((sum, entry) => sum + entry.size, 0);

      // Keep at least half the budget free for the next capture by evicting the
      // oldest profiles first. Caps container ephemeral storage predictably.
      const reserveTarget = Math.floor(this.maxDiskBytes / 2);
      if (this.lastKnownDiskBytes > reserveTarget) {
        await this.enforceDiskBudget(0, existing, reserveTarget);
      }
      if (this.maxDiskBytes - this.lastKnownDiskBytes <= 0) {
        return {
          captured: false,
          kind,
          reason: 'disk_budget',
          detail: `Diagnostic directory already uses ${this.lastKnownDiskBytes} bytes (cap ${this.maxDiskBytes})`,
        };
      }

      const freeBytes = await this.getFreeDiskBytes();
      if (freeBytes !== null && freeBytes < this.minFreeDiskBytes) {
        return {
          captured: false,
          kind,
          reason: 'disk_space',
          detail: `Only ${freeBytes} bytes free on diagnostic volume (minimum ${this.minFreeDiskBytes})`,
        };
      }

      const extension = kind === 'heap' ? 'heapsnapshot' : 'cpuprofile';
      const fileName = `${sanitizeFileSegment(this.workerName)}-${kind}-${now}.${extension}`;
      const filePath = path.join(this.profileDir, fileName);
      const tmpPath = `${filePath}.tmp`;
      const maxFileBytes = Math.max(0, this.maxDiskBytes - this.lastKnownDiskBytes);
      const freeLimit =
        freeBytes === null ? maxFileBytes : Math.max(0, Math.min(maxFileBytes, freeBytes - this.minFreeDiskBytes));
      const writeLimit = Math.min(maxFileBytes, freeLimit);

      let writtenBytes: number;
      try {
        writtenBytes = await this.writeProfile(kind, tmpPath, writeLimit);
        await fs.rename(tmpPath, filePath);
      } catch (err) {
        await fs.rm(tmpPath, { force: true }).catch(() => undefined);
        if (err instanceof DiskBudgetExceededError) {
          return {
            captured: false,
            kind,
            reason: 'disk_budget',
            detail: err.message,
          };
        }
        throw err;
      }

      await fs.chmod(filePath, 0o600).catch(() => undefined);
      const captured: CapturedProfile = {
        captured: true,
        kind,
        file: filePath,
        bytes: writtenBytes,
        reason,
        capturedAt: now,
      };
      this.lastCapture = captured;
      this.lastCaptureAt = now;
      this.lastKnownDiskBytes += writtenBytes;
      log.info(
        { workerName: this.workerName, kind, file: filePath, bytes: writtenBytes, reason },
        'Diagnostic profile captured',
      );
      return captured;
    } finally {
      this.capturing = false;
    }
  }

  private async writeProfile(
    kind: DiagnosticProfileKind,
    tmpPath: string,
    maxBytes: number,
  ): Promise<number> {
    const session = this.sessionFactory();
    session.connect();
    const handles: fs.FileHandle[] = [];
    let totalBytes = 0;

    const append = async (chunk: string | Buffer) => {
      const buffer = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
      totalBytes += buffer.length;
      if (totalBytes > maxBytes) {
        throw new DiskBudgetExceededError(
          `Profile grew past the remaining disk budget (${maxBytes} bytes)`,
        );
      }
      if (handles.length === 0) handles.push(await fs.open(tmpPath, 'w', 0o600));
      await handles[0].write(buffer);
    };

    try {
      if (kind === 'heap') {
        // Stream chunks straight to disk so huge snapshots never buffer in heap.
        let writeChain: Promise<void> = Promise.resolve();
        session.on('HeapProfiler.addHeapSnapshotChunk', (message: any) => {
          const chunk = message?.params?.chunk;
          if (typeof chunk === 'string') {
            writeChain = writeChain.then(() => append(chunk));
          }
        });
        await postAsync(session, 'HeapProfiler.enable');
        try {
          await postAsync(session, 'HeapProfiler.takeHeapSnapshot', {
            reportProgress: false,
            captureNumericValue: true,
          });
        } finally {
          await postAsync(session, 'HeapProfiler.disable').catch(() => undefined);
        }
        await writeChain;
      } else {
        await postAsync(session, 'Profiler.enable');
        await postAsync(session, 'Profiler.start');
        await new Promise<void>((resolve) => setTimeout(resolve, this.cpuProfileDurationMs));
        const result = await postAsync(session, 'Profiler.stop');
        await postAsync(session, 'Profiler.disable');
        const profile = result?.profile ?? {};
        await append(JSON.stringify(profile));
      }
    } finally {
      try {
        session.disconnect();
      } catch {
        // Session already disconnected.
      }
      for (const handle of handles) {
        await handle.close().catch(() => undefined);
      }
    }

    return totalBytes;
  }

  private async listProfiles(): Promise<Array<{ file: string; size: number; mtimeMs: number }>> {
    let entries: string[];
    try {
      entries = await fs.readdir(this.profileDir);
    } catch (err: any) {
      if (err?.code === 'ENOENT') return [];
      throw err;
    }
    const profiles: Array<{ file: string; size: number; mtimeMs: number }> = [];
    for (const name of entries) {
      if (!name.endsWith('.heapsnapshot') && !name.endsWith('.cpuprofile')) continue;
      const file = path.join(this.profileDir, name);
      try {
        const stat = await fs.stat(file);
        if (stat.isFile()) profiles.push({ file, size: stat.size, mtimeMs: stat.mtimeMs });
      } catch {
        // File vanished between readdir and stat.
      }
    }
    return profiles.sort((a, b) => a.mtimeMs - b.mtimeMs);
  }

  private async enforceDiskBudget(
    incomingBytes: number,
    existing?: Array<{ file: string; size: number; mtimeMs: number }>,
    targetCap: number = this.maxDiskBytes,
  ): Promise<{ freedBytes: number; remainingBytes: number }> {
    const profiles = existing ?? (await this.listProfiles());
    let total = profiles.reduce((sum, entry) => sum + entry.size, 0);
    let freedBytes = 0;
    for (const profile of profiles) {
      if (total + incomingBytes <= targetCap) break;
      try {
        await fs.rm(profile.file, { force: true });
        total -= profile.size;
        freedBytes += profile.size;
      } catch {
        // Best-effort eviction; continue with older entries.
      }
    }
    this.lastKnownDiskBytes = Math.max(0, total);
    return { freedBytes, remainingBytes: total };
  }

  private async getFreeDiskBytes(): Promise<number | null> {
    const statfs = (fs as unknown as { statfs?: (p: string) => Promise<{ bavail: number; bsize: number }> }).statfs;
    if (typeof statfs !== 'function') return null;
    try {
      const stats = await statfs(this.profileDir);
      return Number(stats.bavail) * Number(stats.bsize);
    } catch {
      return null;
    }
  }
}

class DiskBudgetExceededError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'DiskBudgetExceededError';
  }
}

// ---------------------------------------------------------------------------
// Process-wide registry shared by workers and the diagnostics route.
// ---------------------------------------------------------------------------

const profilers = new Map<string, WorkerDiagnosticProfiler>();

export function registerDiagnosticProfiler(profiler: WorkerDiagnosticProfiler): WorkerDiagnosticProfiler {
  profilers.set(profiler.workerName, profiler);
  return profiler;
}

export function getDiagnosticProfiler(workerName: string): WorkerDiagnosticProfiler {
  const existing = profilers.get(workerName);
  if (existing) return existing;
  return registerDiagnosticProfiler(new WorkerDiagnosticProfiler({ workerName }));
}

export function listDiagnosticProfilers(): WorkerDiagnosticProfiler[] {
  return Array.from(profilers.values());
}

/** Test helper: clears the process-wide profiler registry. */
export function resetDiagnosticProfilers(): void {
  for (const profiler of profilers.values()) profiler.stop();
  profilers.clear();
}
