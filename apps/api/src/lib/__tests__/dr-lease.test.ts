import { describe, it, expect, vi, beforeEach } from 'vitest';
import {
  DrLeaseCoordinator,
  InMemoryDrLeaseStore,
  computeRpoLag,
  measureRpoLag,
  type DrLeaseStore,
  type LedgerSource,
} from '../dr-lease';
import { prometheusMetricsService } from '../../modules/metrics/prometheus.service';
import {
  getDRStatus,
  resetDRState,
  runDrDrill,
  type DRConfig,
} from '../../../../../scripts/dr-failover';

const testConfig: DRConfig = {
  primaryDatabaseUrl: 'postgresql://user:pass@primary-db.internal:5432/db',
  secondaryDatabaseUrl: 'postgresql://user:pass@secondary-db.internal:5432/db_failover',
  primaryRedisUrl: 'redis://primary-redis.internal:6379',
  secondaryRedisUrl: 'redis://secondary-redis.internal:6379',
  healthCheckTimeoutMs: 1000,
  maxConsecutiveFailures: 3,
};

describe('DrLeaseCoordinator — fencing epochs (#1182)', () => {
  it('issues monotonically increasing epochs on promotion', async () => {
    const store = new InMemoryDrLeaseStore();
    const primary = new DrLeaseCoordinator({ store, region: 'PRIMARY', holderId: 'p1' });
    const standby = new DrLeaseCoordinator({ store, region: 'SECONDARY', holderId: 's1' });

    const first = await primary.promote();
    const second = await standby.promote();
    const third = await primary.promote();

    expect(first.epoch).toBe(1);
    expect(second.epoch).toBe(2);
    expect(third.epoch).toBe(3);
    expect(primary.getEpoch()).toBe(3);
    expect(standby.getEpoch()).toBe(2);
  });

  it('halts dispatch in a stale-epoch worker immediately when the token increments', async () => {
    const store = new InMemoryDrLeaseStore();
    const onStaleEpoch = vi.fn();
    const primary = new DrLeaseCoordinator({
      store,
      region: 'PRIMARY',
      holderId: 'primary-worker',
      onStaleEpoch,
    });
    const standby = new DrLeaseCoordinator({ store, region: 'SECONDARY', holderId: 'standby-worker' });

    await primary.promote();

    const sent: string[] = [];
    const firstDispatch = await primary.dispatch(async () => {
      sent.push('webhook-1');
      return 'ok';
    });
    expect(firstDispatch.dispatched).toBe(true);
    expect(sent).toEqual(['webhook-1']);

    // Simulated failover: standby promotion increments the fencing token.
    const promoted = await standby.promote();
    expect(promoted.epoch).toBe(2);

    // Stale primary must abort before running the task.
    const staleDispatch = await primary.dispatch(async () => {
      sent.push('webhook-duplicate');
      return 'ok';
    });
    expect(staleDispatch).toEqual({
      dispatched: false,
      reason: 'stale_epoch',
      staleEpoch: 1,
      currentEpoch: 2,
    });
    expect(sent).toEqual(['webhook-1']);
    expect(primary.isStale()).toBe(true);
    expect(onStaleEpoch).toHaveBeenCalledTimes(1);

    // The newly promoted standby dispatches normally.
    const standbyDispatch = await standby.dispatch(async () => {
      sent.push('webhook-2');
      return 'ok';
    });
    expect(standbyDispatch.dispatched).toBe(true);
    expect(sent).toEqual(['webhook-1', 'webhook-2']);
  });

  it('fails closed when the lease store cannot be read', async () => {
    const store: DrLeaseStore = {
      current: vi.fn().mockResolvedValue({ epoch: 1, region: 'PRIMARY', holderId: 'p', expiresAt: new Date() }),
      promote: vi.fn().mockResolvedValue({ epoch: 1, region: 'PRIMARY', holderId: 'p', expiresAt: new Date() }),
    };
    const coordinator = new DrLeaseCoordinator({ store, region: 'PRIMARY', holderId: 'p' });
    await coordinator.promote();

    (store.current as any).mockRejectedValueOnce(new Error('postgres unreachable'));
    const task = vi.fn(async () => 'ok');
    const result = await coordinator.dispatch(task);

    expect(result.dispatched).toBe(false);
    if (!result.dispatched) expect(result.reason).toBe('lease_unavailable');
    expect(task).not.toHaveBeenCalled();
  });

  it('refresh marks a worker stale after another region promotes', async () => {
    const store = new InMemoryDrLeaseStore();
    const primary = new DrLeaseCoordinator({ store, region: 'PRIMARY', holderId: 'p' });
    const standby = new DrLeaseCoordinator({ store, region: 'SECONDARY', holderId: 's' });
    await primary.promote();
    await standby.promote();

    const current = await primary.refresh();
    expect(current?.epoch).toBe(2);
    expect(primary.isStale()).toBe(true);
    expect(await primary.isEpochCurrent()).toBe(false);
  });
});

describe('DR RPO lag measurement (#1182)', () => {
  beforeEach(() => {
    prometheusMetricsService.reset();
  });

  it('converts ledger lag to seconds and compares against the 30s RPO target', () => {
    const ok = computeRpoLag(100, 98);
    expect(ok.ledgerLag).toBe(2);
    expect(ok.rpoLagSeconds).toBe(10);
    expect(ok.withinRpo).toBe(true);

    const breached = computeRpoLag(100, 90);
    expect(breached.ledgerLag).toBe(10);
    expect(breached.rpoLagSeconds).toBe(50);
    expect(breached.withinRpo).toBe(false);
    expect(breached.targetRpoSeconds).toBe(30);
  });

  it('publishes Prometheus DR health gauges', async () => {
    const primary: LedgerSource = { latestLedger: async () => 500 };
    const standby: LedgerSource = { latestLedger: async () => 496 };

    const measurement = await measureRpoLag(primary, standby, {
      now: () => new Date('2026-12-20T00:00:00Z'),
    });

    expect(measurement.ledgerLag).toBe(4);
    expect(measurement.rpoLagSeconds).toBe(20);
    expect(measurement.withinRpo).toBe(true);

    const output = prometheusMetricsService.render();
    expect(output).toContain('stellar_alerts_dr_rpo_lag_seconds{region="standby"} 20');
    expect(output).toContain('stellar_alerts_dr_ledger_lag_ledgers{region="standby"} 4');
  });
});

describe('DR game-day dry-run drill (#1182)', () => {
  beforeEach(() => {
    resetDRState(testConfig);
    process.env.REDIS_URL = testConfig.primaryRedisUrl;
  });

  it('validates standby DB, Redis failover and the fencing transition without mutating state', async () => {
    const result = await runDrDrill({
      config: testConfig,
      dryRun: true,
      dependencies: {
        standbyDatabaseReady: async () => true,
        redisFailoverReady: async () => true,
      },
    });

    expect(result.dryRun).toBe(true);
    expect(result.ok).toBe(true);
    expect(result.checks.standbyDatabaseReady.passed).toBe(true);
    expect(result.checks.redisFailoverReady.passed).toBe(true);
    expect(result.checks.fencingTokenTransition.passed).toBe(true);
    expect(result.epochAfter).toBeGreaterThan(result.epochBefore);
    expect(result.epochBefore).toBe(1);
    expect(result.epochAfter).toBe(2);

    // Non-destructive: active region, DB URL and Redis URL are untouched.
    const status = getDRStatus();
    expect(status.activeRegion).toBe('PRIMARY');
    expect(status.activeDatabaseUrl).toBe(testConfig.primaryDatabaseUrl);
    expect(status.fencingEpoch).toBeNull();
    expect(process.env.REDIS_URL).toBe(testConfig.primaryRedisUrl);
  });

  it('reports a failed drill when standby Redis or database is not ready', async () => {
    const result = await runDrDrill({
      config: testConfig,
      dryRun: true,
      dependencies: {
        standbyDatabaseReady: async () => true,
        redisFailoverReady: async () => false,
      },
    });

    expect(result.ok).toBe(false);
    expect(result.checks.standbyDatabaseReady.passed).toBe(true);
    expect(result.checks.redisFailoverReady.passed).toBe(false);
    expect(result.checks.fencingTokenTransition.passed).toBe(true);
  });
});
