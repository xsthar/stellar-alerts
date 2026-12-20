import { Client } from 'pg';
import { resolvePoolConfig } from '../apps/api/src/lib/db-pool';
import { switchDatabaseUrl } from '../apps/api/src/lib/prisma';
import {
  DrLeaseCoordinator,
  InMemoryDrLeaseStore,
  createDefaultDrLeaseStore,
  measureRpoLag,
  createDatabaseLedgerSource,
  type DrLeaseStore,
  type LedgerSource,
  type RpoMeasurement,
} from '../apps/api/src/lib/dr-lease';

export interface DRConfig {
  primaryDatabaseUrl: string;
  secondaryDatabaseUrl: string;
  primaryRedisUrl: string;
  secondaryRedisUrl: string;
  healthCheckTimeoutMs: number; // Max time per health check (e.g. 5000ms)
  maxConsecutiveFailures: number; // Max failed checks before failover (e.g. 3 checks = 15s)
}

export interface DRStatus {
  activeRegion: 'PRIMARY' | 'SECONDARY';
  primaryHealth: 'HEALTHY' | 'UNHEALTHY' | 'BLACKHOLED';
  secondaryHealth: 'HEALTHY' | 'UNHEALTHY';
  consecutiveFailures: number;
  lastFailoverTime: Date | null;
  activeDatabaseUrl: string;
  activeRedisUrl: string;
  /** Monotonic fencing epoch issued on the last promotion (#1182). */
  fencingEpoch: number | null;
}

const defaultConfig: DRConfig = {
  primaryDatabaseUrl: process.env.DATABASE_URL || 'postgresql://user:password@localhost:5432/stellar_alerts?schema=public',
  secondaryDatabaseUrl: process.env.SECONDARY_DATABASE_URL || 'postgresql://user:password@dr-secondary.internal:5432/stellar_alerts_secondary?schema=public',
  primaryRedisUrl: process.env.REDIS_URL || 'redis://localhost:6379',
  secondaryRedisUrl: process.env.SECONDARY_REDIS_URL || 'redis://dr-secondary.internal:6379',
  healthCheckTimeoutMs: 5000,
  maxConsecutiveFailures: 3, // 3 * 5s = 15s outage detection threshold
};

let currentStatus: DRStatus = {
  activeRegion: 'PRIMARY',
  primaryHealth: 'HEALTHY',
  secondaryHealth: 'HEALTHY',
  consecutiveFailures: 0,
  lastFailoverTime: null,
  activeDatabaseUrl: defaultConfig.primaryDatabaseUrl,
  activeRedisUrl: defaultConfig.primaryRedisUrl,
  fencingEpoch: null,
};

let leaseCoordinator: DrLeaseCoordinator | null = null;

/**
 * Returns the process-wide DR lease coordinator used for promotion fencing.
 * Production uses the durable PostgreSQL lease store; tests use in-memory.
 */
export function getDrLeaseCoordinator(region = 'SECONDARY'): DrLeaseCoordinator {
  if (!leaseCoordinator) {
    leaseCoordinator = new DrLeaseCoordinator({
      store: createDefaultDrLeaseStore(),
      region,
      holderId: `dr-${region.toLowerCase()}-${process.pid}`,
    });
  }
  return leaseCoordinator;
}

/** Test/DI hook to install a coordinator backed by a specific store. */
export function setDrLeaseCoordinator(coordinator: DrLeaseCoordinator | null): void {
  leaseCoordinator = coordinator;
}

let isBlackholed = false;

/**
 * Simulates a primary region DNS blackhole outage for testing failover detection.
 */
export function simulateDNSBlackhole(enable: boolean = true): void {
  isBlackholed = enable;
  if (enable) {
    currentStatus.primaryHealth = 'BLACKHOLED';
    console.warn('[DR Failover Engine] 🔴 Primary region DNS blackhole simulated!');
  } else {
    currentStatus.primaryHealth = 'HEALTHY';
    console.log('[DR Failover Engine] 🟢 Primary region DNS blackhole cleared.');
  }
}

/**
 * Probes Postgres with `SELECT 1`, honoring the configured health-check timeout.
 */
export async function probePrimaryDatabase(
  databaseUrl: string,
  timeoutMs: number,
): Promise<boolean> {
  const poolConfig = resolvePoolConfig(databaseUrl);
  const client = new Client({
    connectionString: poolConfig.connectionString,
    connectionTimeoutMillis: timeoutMs,
  });

  try {
    await client.connect();
    await client.query('SELECT 1');
    return true;
  } catch {
    return false;
  } finally {
    await client.end().catch(() => undefined);
  }
}

/**
 * Checks primary region health (Postgres response ping).
 */
export async function checkPrimaryHealth(config: DRConfig = defaultConfig): Promise<boolean> {
  if (isBlackholed) {
    return false;
  }

  return probePrimaryDatabase(config.primaryDatabaseUrl, config.healthCheckTimeoutMs);
}

/**
 * Executes automatic or manual failover to secondary region.
 * Switches DB and Redis connection strings and promotes secondary pool.
 */
export async function triggerFailover(
  config: DRConfig = defaultConfig,
  coordinator: DrLeaseCoordinator = getDrLeaseCoordinator(),
): Promise<DRStatus> {
  console.error('[DR Failover Engine] 🚨 PRIMARY REGION OUTAGE DETECTED! Initiating promotion to secondary region...');

  // Fence the old primary before switching traffic: the monotonic epoch makes
  // every worker holding an older token fail closed on its next dispatch.
  const lease = await coordinator.promote();

  await switchDatabaseUrl(config.secondaryDatabaseUrl);
  process.env.REDIS_URL = config.secondaryRedisUrl;

  currentStatus = {
    ...currentStatus,
    activeRegion: 'SECONDARY',
    primaryHealth: 'UNHEALTHY',
    secondaryHealth: 'HEALTHY',
    lastFailoverTime: new Date(),
    activeDatabaseUrl: config.secondaryDatabaseUrl,
    activeRedisUrl: config.secondaryRedisUrl,
    fencingEpoch: lease.epoch,
  };

  console.log(`[DR Failover Engine] ✅ Secondary region promoted successfully. Active DB: ${currentStatus.activeDatabaseUrl}`);
  return currentStatus;
}

/**
 * Monitors primary health periodically and triggers failover within 15 seconds of sustained outage.
 */
export async function monitorAndFailover(
  config: DRConfig = defaultConfig,
  probeHealth: () => Promise<boolean> = () => checkPrimaryHealth(config)
): Promise<DRStatus> {
  const isHealthy = await probeHealth();

  if (!isHealthy) {
    currentStatus.consecutiveFailures += 1;
    console.warn(`[DR Failover Engine] ⚠️ Health check failed (${currentStatus.consecutiveFailures}/${config.maxConsecutiveFailures})`);

    // If 15s threshold reached (3 checks * 5s), trigger failover
    if (currentStatus.consecutiveFailures >= config.maxConsecutiveFailures && currentStatus.activeRegion === 'PRIMARY') {
      return await triggerFailover(config);
    }
  } else {
    currentStatus.consecutiveFailures = 0;
  }

  return currentStatus;
}

/**
 * Returns current Multi-Region DR Status.
 */
export function getDRStatus(): DRStatus {
  return { ...currentStatus };
}

/**
 * Resets DR state back to initial primary configuration.
 */
export function resetDRState(config: DRConfig = defaultConfig): void {
  isBlackholed = false;
  currentStatus = {
    activeRegion: 'PRIMARY',
    primaryHealth: 'HEALTHY',
    secondaryHealth: 'HEALTHY',
    consecutiveFailures: 0,
    lastFailoverTime: null,
    activeDatabaseUrl: config.primaryDatabaseUrl,
    activeRedisUrl: config.primaryRedisUrl,
    fencingEpoch: null,
  };
  leaseCoordinator = null;
}

/**
 * Long-running failover monitor that probes primary health on an interval and
 * promotes the secondary database when the outage threshold is reached.
 */
export class FailoverManager {
  private timer: ReturnType<typeof setInterval> | null = null;
  private readonly probe: () => Promise<boolean>;

  constructor(
    private readonly config: DRConfig = defaultConfig,
    probeHealth?: () => Promise<boolean>,
  ) {
    this.probe = probeHealth ?? (() => checkPrimaryHealth(this.config));
  }

  async evaluatePromotion(): Promise<DRStatus> {
    return monitorAndFailover(this.config, this.probe);
  }

  start(probeIntervalMs: number = defaultConfig.healthCheckTimeoutMs): void {
    this.stop();
    this.timer = setInterval(() => {
      void this.evaluatePromotion();
    }, probeIntervalMs);
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  getStatus(): DRStatus {
    return getDRStatus();
  }
}

// ── RPO verification and non-destructive drill mode (#1182) ─────────────────

export interface DRDrillCheck {
  name: string;
  passed: boolean;
  detail: string;
  durationMs: number;
}

export interface DRDrillDependencies {
  standbyDatabaseReady?: (config: DRConfig) => Promise<boolean>;
  redisFailoverReady?: (config: DRConfig) => Promise<boolean>;
  /** Override the isolated fencing simulation store (tests). */
  fencingStore?: DrLeaseStore;
}

export interface DRDrillResult {
  dryRun: boolean;
  ok: boolean;
  startedAt: Date;
  completedAt: Date;
  durationMs: number;
  epochBefore: number;
  epochAfter: number;
  checks: {
    standbyDatabaseReady: DRDrillCheck;
    redisFailoverReady: DRDrillCheck;
    fencingTokenTransition: DRDrillCheck;
  };
  notes: string[];
}

async function probeSecondaryRedis(config: DRConfig): Promise<boolean> {
  if (!config.secondaryRedisUrl) return false;
  try {
    const mod: any = await import('ioredis');
    const RedisCtor = mod.default ?? mod;
    const client = new RedisCtor(config.secondaryRedisUrl, {
      lazyConnect: true,
      connectTimeout: config.healthCheckTimeoutMs,
      maxRetriesPerRequest: 0,
      retryStrategy: () => null,
    });
    try {
      await client.connect();
      const pong = await client.ping();
      return pong === 'PONG';
    } finally {
      client.disconnect();
    }
  } catch {
    return false;
  }
}

async function measureStandbyDatabaseReady(config: DRConfig): Promise<boolean> {
  return probePrimaryDatabase(config.secondaryDatabaseUrl, config.healthCheckTimeoutMs);
}

/**
 * Non-destructive DR drill: validates standby database readiness, Redis
 * failover reachability and the fencing-token transition using an isolated
 * in-memory lease store. It never switches DATABASE_URL/REDIS_URL and never
 * mutates the active DR region status.
 */
export async function runDrDrill(
  options: {
    config?: DRConfig;
    dryRun?: boolean;
    dependencies?: DRDrillDependencies;
  } = {},
): Promise<DRDrillResult> {
  const config = options.config ?? defaultConfig;
  const dependencies = options.dependencies ?? {};
  const startedAt = new Date();
  const notes: string[] = [];

  const timed = async (
    name: string,
    fn: () => Promise<{ passed: boolean; detail: string }>,
  ): Promise<DRDrillCheck> => {
    const start = Date.now();
    try {
      const outcome = await fn();
      return { name, passed: outcome.passed, detail: outcome.detail, durationMs: Date.now() - start };
    } catch (err) {
      return {
        name,
        passed: false,
        detail: err instanceof Error ? err.message : String(err),
        durationMs: Date.now() - start,
      };
    }
  };

  const standbyDatabaseReady = await timed('standbyDatabaseReady', async () => {
    const probe = dependencies.standbyDatabaseReady ?? measureStandbyDatabaseReady;
    const ready = await probe(config);
    return {
      passed: ready,
      detail: ready
        ? 'Standby PostgreSQL accepted a readiness probe'
        : 'Standby PostgreSQL did not respond to the readiness probe',
    };
  });

  const redisFailoverReady = await timed('redisFailoverReady', async () => {
    const probe = dependencies.redisFailoverReady ?? probeSecondaryRedis;
    const ready = await probe(config);
    return {
      passed: ready,
      detail: ready
        ? 'Secondary Redis answered PING'
        : 'Secondary Redis did not answer PING',
    };
  });

  let epochBefore = 0;
  let epochAfter = 0;
  const fencingTokenTransition = await timed('fencingTokenTransition', async () => {
    const store = dependencies.fencingStore ?? new InMemoryDrLeaseStore();
    const oldPrimary = new DrLeaseCoordinator({
      store,
      region: 'PRIMARY',
      holderId: 'drill-old-primary',
    });
    const standby = new DrLeaseCoordinator({
      store,
      region: 'SECONDARY',
      holderId: 'drill-standby',
    });

    const initial = await oldPrimary.promote();
    epochBefore = initial.epoch;
    let primaryDispatches = 0;
    const beforePromotion = await oldPrimary.dispatch(async () => {
      primaryDispatches += 1;
      return 'ok';
    });
    const promotion = await standby.promote();
    epochAfter = promotion.epoch;
    const afterPromotionPrimary = await oldPrimary.dispatch(async () => {
      primaryDispatches += 1;
      return 'ok';
    });
    let standbyDispatches = 0;
    const afterPromotionStandby = await standby.dispatch(async () => {
      standbyDispatches += 1;
      return 'ok';
    });

    const passed =
      beforePromotion.dispatched === true &&
      promotion.epoch > initial.epoch &&
      afterPromotionPrimary.dispatched === false &&
      afterPromotionPrimary.reason === 'stale_epoch' &&
      afterPromotionStandby.dispatched === true &&
      primaryDispatches === 1 &&
      standbyDispatches === 1;

    return {
      passed,
      detail: passed
        ? `Fencing epoch advanced ${initial.epoch} -> ${promotion.epoch}; stale primary aborted, standby dispatched`
        : 'Fencing transition did not abort the stale-epoch primary',
    };
  });

  if (options.dryRun !== false) {
    notes.push('Dry-run: DATABASE_URL, REDIS_URL and active DR region were not modified');
  }

  const completedAt = new Date();
  const checks = { standbyDatabaseReady, redisFailoverReady, fencingTokenTransition };
  return {
    dryRun: options.dryRun !== false,
    ok: checks.standbyDatabaseReady.passed && checks.redisFailoverReady.passed && checks.fencingTokenTransition.passed,
    startedAt,
    completedAt,
    durationMs: completedAt.getTime() - startedAt.getTime(),
    epochBefore,
    epochAfter,
    checks,
    notes,
  };
}

/**
 * Measures replication RPO lag between primary and standby databases and
 * publishes the Prometheus DR health gauges.
 */
export async function checkDrRpoLag(
  config: DRConfig = defaultConfig,
  sources?: { primary?: LedgerSource; standby?: LedgerSource },
): Promise<RpoMeasurement> {
  const primary = sources?.primary ?? createDatabaseLedgerSource(config.primaryDatabaseUrl, config.healthCheckTimeoutMs);
  const standby = sources?.standby ?? createDatabaseLedgerSource(config.secondaryDatabaseUrl, config.healthCheckTimeoutMs);
  return measureRpoLag(primary, standby);
}

if (require.main === module) {
  const args = process.argv.slice(2);
  if (args.includes('--dry-run')) {
    void runDrDrill({ dryRun: true })
      .then((result) => {
        console.log(JSON.stringify(result, null, 2));
        if (!result.ok) process.exitCode = 1;
      })
      .catch((err) => {
        console.error('[DR Failover Engine] Drill failed:', err);
        process.exitCode = 1;
      });
  } else {
    console.log(JSON.stringify(getDRStatus(), null, 2));
  }
}
