import { describe, it, expect, vi, afterEach } from 'vitest';
import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import {
  WorkerDiagnosticProfiler,
  analyzeHeapTrend,
  linearRegression,
  type HeapSample,
  type InspectorSessionLike,
} from '../diagnostic-profiler';

function makeSamples(values: number[], stepMs = 60_000, start = 0): HeapSample[] {
  return values.map((heapUsedBytes, index) => ({
    timestamp: start + index * stepMs,
    heapUsedBytes,
    heapTotalBytes: heapUsedBytes + 1024,
    rssBytes: heapUsedBytes + 2048,
    postGc: true,
  }));
}

function makeInspectorSession(profile: Record<string, unknown> = { nodes: [], samples: [] }) {
  const listeners = new Map<string, Array<(message: any) => void>>();
  const session: InspectorSessionLike & { methods: string[] } = {
    methods: [],
    connect: vi.fn(),
    disconnect: vi.fn(),
    on: vi.fn((event: string, listener: (message: any) => void) => {
      const list = listeners.get(event) ?? [];
      list.push(listener);
      listeners.set(event, list);
    }),
    post: vi.fn((method: string, _params?: Record<string, unknown>, callback?: (err: Error | null, result?: any) => void) => {
      session.methods.push(method);
      if (method === 'HeapProfiler.takeHeapSnapshot') {
        for (const listener of listeners.get('HeapProfiler.addHeapSnapshotChunk') ?? []) {
          listener({ params: { chunk: '{"snapshot":' } });
          listener({ params: { chunk: '{"meta":{}}}' } });
        }
        callback?.(null, {});
        return;
      }
      if (method === 'Profiler.stop') {
        callback?.(null, { profile });
        return;
      }
      callback?.(null, {});
    }),
  };
  return session;
}

const tempDirs: string[] = [];
async function makeTempDir(): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), 'diag-profiler-test-'));
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop()!;
    await fs.rm(dir, { recursive: true, force: true }).catch(() => undefined);
  }
});

describe('linearRegression', () => {
  it('returns zero slope for a flat series', () => {
    const result = linearRegression([
      { x: 0, y: 100 },
      { x: 1, y: 100 },
      { x: 2, y: 100 },
    ]);
    expect(result.slope).toBe(0);
    expect(result.rSquared).toBe(1);
  });

  it('computes the hourly slope for a steadily growing series', () => {
    const result = linearRegression([
      { x: 0, y: 100 },
      { x: 1, y: 120 },
      { x: 2, y: 140 },
    ]);
    expect(result.slope).toBeCloseTo(20, 6);
    expect(result.rSquared).toBeCloseTo(1, 6);
  });
});

describe('analyzeHeapTrend — leak-slope detector', () => {
  it('does not flag a flat post-GC heap', () => {
    const analysis = analyzeHeapTrend(makeSamples([100, 100, 100, 100, 100]));
    expect(analysis.isLeaking).toBe(false);
    expect(analysis.slopeBytesPerHour).toBe(0);
    expect(analysis.sampleCount).toBe(5);
  });

  it('does not flag normal GC sawtooth noise', () => {
    const analysis = analyzeHeapTrend(
      makeSamples([100, 140, 95, 145, 92, 150, 90], 60_000),
      { minGrowthBytesPerHour: 10_000 },
    );
    expect(analysis.isLeaking).toBe(false);
  });

  it('flags a steadily growing post-GC heap', () => {
    // +2 MiB per minute = +120 MiB/hour, strictly monotonic.
    const step = 2 * 1024 * 1024;
    const samples = makeSamples([0, 1, 2, 3, 4, 5].map((i) => i * step));
    const analysis = analyzeHeapTrend(samples);

    expect(analysis.isLeaking).toBe(true);
    expect(analysis.slopeBytesPerHour).toBeCloseTo(step * 60, 0);
    expect(analysis.monotonicRatio).toBe(1);
    expect(analysis.rSquared).toBeGreaterThan(0.99);
    expect(analysis.lastHeapBytes).toBeGreaterThan(analysis.firstHeapBytes);
  });

  it('ignores samples older than the rolling 15-minute window', () => {
    const stepMs = 60_000;
    const oldLeak = makeSamples([0, 1, 2, 3, 4].map((i) => i * 10_000_000), stepMs, 0);
    // Latest sample is 30 minutes later; reset to a flat recent heap.
    const recent = makeSamples([5_000_000, 5_000_000, 5_000_000, 5_000_000], stepMs, 30 * 60_000);
    const analysis = analyzeHeapTrend([...oldLeak, ...recent]);
    expect(analysis.isLeaking).toBe(false);
    expect(analysis.sampleCount).toBe(4);
    expect(analysis.windowMinutes).toBe(3);
  });

  it('requires the minimum number of samples before declaring a leak', () => {
    const samples = makeSamples([0, 100 * 1024 * 1024]);
    const analysis = analyzeHeapTrend(samples);
    expect(analysis.isLeaking).toBe(false);
  });
});

describe('WorkerDiagnosticProfiler — throttling and capture', () => {
  it('triggers an early warning once per cooldown on sustained growth', async () => {
    let clock = 1_000_000;
    let heap = 0;
    const step = 2 * 1024 * 1024;
    const onLeakWarning = vi.fn();

    const profiler = new WorkerDiagnosticProfiler({
      workerName: 'test-watcher',
      sampleIntervalMs: 60_000,
      windowMs: 15 * 60_000,
      cooldownMs: 5 * 60_000,
      autoCaptureOnLeak: false,
      now: () => clock,
      heapSampler: () => {
        clock += 60_000;
        heap += step;
        return {
          timestamp: clock,
          heapUsedBytes: heap,
          heapTotalBytes: heap + 1024,
          rssBytes: heap + 2048,
          postGc: true,
        };
      },
      onLeakWarning,
    });

    // 4 samples gives enough points for the slope detector.
    await profiler.sampleAndEvaluate();
    await profiler.sampleAndEvaluate();
    await profiler.sampleAndEvaluate();
    expect(onLeakWarning).toHaveBeenCalledTimes(1);

    // Within cooldown: no duplicate warning.
    clock += 60_000;
    heap += step;
    await profiler.sampleAndEvaluate();
    expect(onLeakWarning).toHaveBeenCalledTimes(1);

    // After cooldown (and still inside the 15-minute window): warning fires again.
    clock += 4 * 60_000;
    heap += step;
    await profiler.sampleAndEvaluate();
    expect(onLeakWarning).toHaveBeenCalledTimes(2);
  });

  it('captures a heap snapshot, then throttles repeat captures during cooldown', async () => {
    const dir = await makeTempDir();
    let clock = 5_000_000;
    const session = makeInspectorSession();

    const profiler = new WorkerDiagnosticProfiler({
      workerName: 'watcher',
      profileDir: dir,
      cooldownMs: 60_000,
      now: () => clock,
      sessionFactory: () => session,
    });

    const first = await profiler.captureProfile('heap', 'manual');
    expect(first.captured).toBe(true);
    if (first.captured) {
      expect(first.file.endsWith('.heapsnapshot')).toBe(true);
      expect(await fs.readFile(first.file, 'utf8')).toBe('{"snapshot":{"meta":{}}}');
    }

    // Still inside the 60s cooldown window.
    clock += 30_000;
    const second = await profiler.captureProfile('heap', 'manual');
    expect(second.captured).toBe(false);
    if (!second.captured) {
      expect(second.reason).toBe('cooldown');
      expect(second.nextAllowedAt).toBe(5_000_000 + 60_000);
    }

    // After cooldown expires capture is allowed again.
    clock += 31_000;
    const third = await profiler.captureProfile('cpu', 'manual');
    expect(third.captured).toBe(true);
    if (third.captured) {
      expect(third.file.endsWith('.cpuprofile')).toBe(true);
    }
  });

  it('enforces the disk budget by evicting oldest profiles and refusing oversized captures', async () => {
    const dir = await makeTempDir();
    let clock = 10_000_000;
    const session = makeInspectorSession({ nodes: 'x'.repeat(200) });

    const profiler = new WorkerDiagnosticProfiler({
      workerName: 'dispatcher',
      profileDir: dir,
      cooldownMs: 0,
      maxDiskBytes: 220,
      minFreeDiskBytes: 0,
      now: () => clock,
      sessionFactory: () => session,
    });

    const first = await profiler.captureProfile('cpu', 'seed');
    expect(first.captured).toBe(true);

    // Second capture (approx 208 bytes) needs room: oldest profile is evicted.
    clock += 1_000;
    const second = await profiler.captureProfile('cpu', 'seed-2');
    expect(second.captured).toBe(true);

    const files = (await fs.readdir(dir)).filter((f) => f.endsWith('.cpuprofile'));
    expect(files.length).toBeLessThanOrEqual(1);

    // A profile larger than the whole budget is rejected, not written.
    const hugeSession = makeInspectorSession({ nodes: 'y'.repeat(10_000) });
    const tight = new WorkerDiagnosticProfiler({
      workerName: 'dispatcher',
      profileDir: dir,
      cooldownMs: 0,
      maxDiskBytes: 220,
      minFreeDiskBytes: 0,
      now: () => {
        clock += 1_000;
        return clock;
      },
      sessionFactory: () => hugeSession,
    });
    const rejected = await tight.captureProfile('cpu', 'too-big');
    expect(rejected.captured).toBe(false);
    if (!rejected.captured) expect(rejected.reason).toBe('disk_budget');
  });

  it('automatically captures a heap snapshot when a leak trend is detected', async () => {
    const dir = await makeTempDir();
    let clock = 20_000_000;
    let heap = 0;
    const step = 2 * 1024 * 1024;
    const session = makeInspectorSession();

    const profiler = new WorkerDiagnosticProfiler({
      workerName: 'auto-worker',
      profileDir: dir,
      windowMs: 15 * 60_000,
      cooldownMs: 15 * 60_000,
      autoCaptureOnLeak: true,
      now: () => clock,
      heapSampler: () => {
        clock += 60_000;
        heap += step;
        return {
          timestamp: clock,
          heapUsedBytes: heap,
          heapTotalBytes: heap + 1024,
          rssBytes: heap + 2048,
          postGc: true,
        };
      },
      sessionFactory: () => session,
    });

    await profiler.sampleAndEvaluate();
    await profiler.sampleAndEvaluate();
    await profiler.sampleAndEvaluate();

    expect(profiler.getStatus().lastCapture?.kind).toBe('heap');
    expect(session.methods).toContain('HeapProfiler.takeHeapSnapshot');
  });

  it('start()/stop() manage the sampling timer', () => {
    const profiler = new WorkerDiagnosticProfiler({
      workerName: 'timer-worker',
      sampleIntervalMs: 60_000,
      autoCaptureOnLeak: false,
      heapSampler: () => ({
        timestamp: Date.now(),
        heapUsedBytes: 100,
        heapTotalBytes: 200,
        rssBytes: 300,
        postGc: false,
      }),
    });
    profiler.start();
    expect(profiler.isRunning()).toBe(true);
    expect(profiler.getStatus().sampleCount).toBeGreaterThanOrEqual(1);
    profiler.stop();
    expect(profiler.isRunning()).toBe(false);
  });
});
