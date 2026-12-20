/**
 * DrLeaseCoordinator (#1182)
 *
 * Active-passive disaster-recovery leadership lease with monotonic fencing
 * epochs. Promotion of a standby region atomically increments the epoch in
 * PostgreSQL (or an external lock store). Any worker still holding an older
 * epoch is fenced off before its next dispatch, which prevents split-brain
 * duplicate webhooks when both regions believe they are primary.
 *
 * Also contains the RPO lag calculator (ledger lag between primary ingestion
 * and standby replication) and publishes a Prometheus DR health gauge.
 */
import crypto from 'node:crypto';
import { prisma } from './prisma';
import { createLogger } from './logger';
import { prometheusMetricsService } from '../modules/metrics/prometheus.service';

const log = createLogger({ module: 'DrLeaseCoordinator' });

export const DEFAULT_RPO_TARGET_SECONDS = 30;
export const DEFAULT_RTO_TARGET_SECONDS = 120;
export const STELLAR_LEDGER_CLOSE_SECONDS = 5;
const DEFAULT_LEASE_TTL_MS = 30_000;

export interface LeaseRecord {
  epoch: number;
  region: string;
  holderId: string;
  expiresAt: Date;
}

export interface DrLeaseStore {
  /** Current persisted lease, or null when no region has ever promoted. */
  current(): Promise<LeaseRecord | null>;
  /**
   * Atomically promotes `region` and increments the monotonic fencing epoch.
   * The returned record is the new authoritative epoch.
   */
  promote(region: string, holderId: string, ttlMs: number, now: Date): Promise<LeaseRecord>;
}

/** In-memory store used by tests, dry-run drills and single-process dev. */
export class InMemoryDrLeaseStore implements DrLeaseStore {
  private record: LeaseRecord | null = null;

  async current(): Promise<LeaseRecord | null> {
    return this.record ? { ...this.record, expiresAt: new Date(this.record.expiresAt) } : null;
  }

  async promote(region: string, holderId: string, ttlMs: number, now: Date): Promise<LeaseRecord> {
    const epoch = (this.record?.epoch ?? 0) + 1;
    this.record = {
      epoch,
      region,
      holderId,
      expiresAt: new Date(now.getTime() + ttlMs),
    };
    return { ...this.record, expiresAt: new Date(this.record.expiresAt) };
  }
}

/**
 * Durable PostgreSQL lease store (`dr_lease_state`, one row per key).
 * The epoch increment is a single atomic `INSERT ... ON CONFLICT DO UPDATE
 * ... RETURNING`, so concurrent promotions serialize in the database and can
 * never issue duplicate epochs.
 */
export class PostgresDrLeaseStore implements DrLeaseStore {
  private schemaReady: Promise<void> | null = null;

  constructor(private readonly key: string = 'primary') {}

  private ensureSchema(): Promise<void> {
    if (!this.schemaReady) {
      this.schemaReady = (async () => {
        await prisma.$executeRawUnsafe(`
          CREATE TABLE IF NOT EXISTS "dr_lease_state" (
            "key" TEXT PRIMARY KEY,
            "epoch" INTEGER NOT NULL,
            "region" TEXT NOT NULL,
            "holder_id" TEXT NOT NULL,
            "expires_at" TIMESTAMPTZ NOT NULL,
            "updated_at" TIMESTAMPTZ NOT NULL DEFAULT NOW()
          )
        `);
      })().catch((err) => {
        this.schemaReady = null;
        throw err;
      });
    }
    return this.schemaReady;
  }

  async current(): Promise<LeaseRecord | null> {
    await this.ensureSchema();
    const rows = (await prisma.$queryRawUnsafe(
      `SELECT "epoch", "region", "holder_id", "expires_at" FROM "dr_lease_state" WHERE "key" = $1`,
      this.key,
    )) as Array<{ epoch: number; region: string; holder_id: string; expires_at: Date | string }>;
    if (rows.length === 0) return null;
    const row = rows[0];
    return {
      epoch: Number(row.epoch),
      region: row.region,
      holderId: row.holder_id,
      expiresAt: row.expires_at instanceof Date ? row.expires_at : new Date(row.expires_at),
    };
  }

  async promote(region: string, holderId: string, ttlMs: number, now: Date): Promise<LeaseRecord> {
    await this.ensureSchema();
    const expiresAt = new Date(now.getTime() + ttlMs);
    const rows = (await prisma.$queryRawUnsafe(
      `
        INSERT INTO "dr_lease_state" ("key", "epoch", "region", "holder_id", "expires_at", "updated_at")
        VALUES ($1, 1, $2, $3, $4, NOW())
        ON CONFLICT ("key") DO UPDATE SET
          "epoch" = "dr_lease_state"."epoch" + 1,
          "region" = EXCLUDED."region",
          "holder_id" = EXCLUDED."holder_id",
          "expires_at" = EXCLUDED."expires_at",
          "updated_at" = NOW()
        RETURNING "epoch", "region", "holder_id", "expires_at"
      `,
      this.key,
      region,
      holderId,
      expiresAt,
    )) as Array<{ epoch: number; region: string; holder_id: string; expires_at: Date | string }>;
    const row = rows[0];
    return {
      epoch: Number(row.epoch),
      region: row.region,
      holderId: row.holder_id,
      expiresAt: row.expires_at instanceof Date ? row.expires_at : new Date(row.expires_at),
    };
  }
}

/** Selects the durable PostgreSQL store in production, in-memory in tests/dev. */
export function createDefaultDrLeaseStore(): DrLeaseStore {
  if (
    process.env.DR_LEASE_STORE === 'memory' ||
    process.env.NODE_ENV === 'test' ||
    process.env.VITEST
  ) {
    return new InMemoryDrLeaseStore();
  }
  return new PostgresDrLeaseStore();
}

export type FencedDispatchResult<T> =
  | { dispatched: true; result: T; epoch: number }
  | {
      dispatched: false;
      reason: 'stale_epoch' | 'lease_unavailable';
      staleEpoch: number | null;
      currentEpoch: number | null;
    };

export interface DrLeaseCoordinatorOptions {
  store?: DrLeaseStore;
  region: string;
  holderId?: string;
  ttlMs?: number;
  now?: () => Date;
  onStaleEpoch?: (info: { region: string; staleEpoch: number | null; currentEpoch: number | null }) => void;
}

export class DrLeaseCoordinator {
  readonly region: string;
  readonly holderId: string;
  private readonly store: DrLeaseStore;
  private readonly ttlMs: number;
  private readonly now: () => Date;
  private readonly onStaleEpoch?: DrLeaseCoordinatorOptions['onStaleEpoch'];
  private localEpoch: number | null = null;
  private stale = false;

  constructor(options: DrLeaseCoordinatorOptions) {
    this.region = options.region;
    this.store = options.store ?? createDefaultDrLeaseStore();
    this.holderId = options.holderId ?? `${options.region}-${process.pid}-${crypto.randomUUID().slice(0, 8)}`;
    this.ttlMs = options.ttlMs ?? DEFAULT_LEASE_TTL_MS;
    this.now = options.now ?? (() => new Date());
    this.onStaleEpoch = options.onStaleEpoch;
  }

  getEpoch(): number | null {
    return this.localEpoch;
  }

  isStale(): boolean {
    return this.stale;
  }

  /** Promotes this region and adopts the newly issued fencing epoch. */
  async promote(): Promise<LeaseRecord> {
    const record = await this.store.promote(this.region, this.holderId, this.ttlMs, this.now());
    this.localEpoch = record.epoch;
    this.stale = false;
    prometheusMetricsService.setDrFencingEpoch(record.epoch);
    prometheusMetricsService.setDrRegionLeadership(this.region.toLowerCase());
    log.info(
      { region: this.region, holderId: this.holderId, epoch: record.epoch },
      'DR leadership promoted with new fencing epoch',
    );
    return record;
  }

  /**
   * Re-reads the store and marks this worker stale when a higher fencing epoch
   * has been issued (standby promotion / failover).
   */
  async refresh(): Promise<LeaseRecord | null> {
    const current = await this.store.current();
    if (current && this.localEpoch !== null && current.epoch !== this.localEpoch) {
      this.markStale(current);
    }
    return current;
  }

  /** True only when `epoch` is still the authoritative epoch in the store. */
  async isEpochCurrent(epoch: number | null = this.localEpoch): Promise<boolean> {
    if (epoch === null) return false;
    let current: LeaseRecord | null;
    try {
      current = await this.store.current();
    } catch (err) {
      log.error(
        { err: err instanceof Error ? err.message : String(err), region: this.region },
        'Could not read DR lease; failing closed',
      );
      return false;
    }
    if (!current || current.epoch !== epoch) {
      if (current && epoch === this.localEpoch) this.markStale(current);
      return false;
    }
    return true;
  }

  /**
   * Runs a dispatch task only while this worker's fencing epoch is current.
   * A stale-epoch worker aborts immediately without invoking `task`.
   */
  async dispatch<T>(task: () => Promise<T>): Promise<FencedDispatchResult<T>> {
    const epoch = this.localEpoch;
    if (epoch === null) {
      return { dispatched: false, reason: 'stale_epoch', staleEpoch: null, currentEpoch: null };
    }

    let current: LeaseRecord | null;
    try {
      current = await this.store.current();
    } catch (err) {
      log.error(
        { err: err instanceof Error ? err.message : String(err), region: this.region },
        'DR lease store unreachable; halting dispatch to avoid split-brain',
      );
      return { dispatched: false, reason: 'lease_unavailable', staleEpoch: epoch, currentEpoch: null };
    }

    if (!current || current.epoch !== epoch) {
      if (current) this.markStale(current);
      return {
        dispatched: false,
        reason: 'stale_epoch',
        staleEpoch: epoch,
        currentEpoch: current?.epoch ?? null,
      };
    }

    const result = await task();
    return { dispatched: true, result, epoch };
  }

  /** Alias of {@link dispatch} for non-dispatch fenced work. */
  runFenced<T>(task: () => Promise<T>): Promise<FencedDispatchResult<T>> {
    return this.dispatch(task);
  }

  private markStale(current: LeaseRecord): void {
    const wasStale = this.stale;
    this.stale = true;
    if (!wasStale) {
      log.warn(
        { region: this.region, staleEpoch: this.localEpoch, currentEpoch: current.epoch, currentRegion: current.region },
        'Fencing epoch advanced; aborting further dispatch from this worker',
      );
      this.onStaleEpoch?.({
        region: this.region,
        staleEpoch: this.localEpoch,
        currentEpoch: current.epoch,
      });
    }
  }
}

// ---------------------------------------------------------------------------
// RPO lag verification
// ---------------------------------------------------------------------------

export interface LedgerSource {
  /** Latest ledger sequence durably ingested/replicated by this region. */
  latestLedger(): Promise<number>;
}

export interface RpoMeasurement {
  primaryLedger: number;
  standbyLedger: number;
  ledgerLag: number;
  rpoLagSeconds: number;
  withinRpo: boolean;
  targetRpoSeconds: number;
  measuredAt: Date;
}

export function computeRpoLag(
  primaryLedger: number,
  standbyLedger: number,
  measuredAt: Date = new Date(),
  options: { ledgerCloseSeconds?: number; targetRpoSeconds?: number } = {},
): RpoMeasurement {
  const ledgerCloseSeconds = options.ledgerCloseSeconds ?? STELLAR_LEDGER_CLOSE_SECONDS;
  const targetRpoSeconds = options.targetRpoSeconds ?? DEFAULT_RPO_TARGET_SECONDS;
  const ledgerLag = Math.max(0, Math.round(primaryLedger) - Math.round(standbyLedger));
  const rpoLagSeconds = ledgerLag * ledgerCloseSeconds;
  return {
    primaryLedger: Math.round(primaryLedger),
    standbyLedger: Math.round(standbyLedger),
    ledgerLag,
    rpoLagSeconds,
    withinRpo: rpoLagSeconds <= targetRpoSeconds,
    targetRpoSeconds,
    measuredAt,
  };
}

export async function measureRpoLag(
  primary: LedgerSource,
  standby: LedgerSource,
  options: { now?: () => Date; regionLabel?: string; ledgerCloseSeconds?: number; targetRpoSeconds?: number } = {},
): Promise<RpoMeasurement> {
  const [primaryLedger, standbyLedger] = await Promise.all([
    primary.latestLedger(),
    standby.latestLedger(),
  ]);
  const measurement = computeRpoLag(primaryLedger, standbyLedger, options.now?.() ?? new Date(), {
    ledgerCloseSeconds: options.ledgerCloseSeconds,
    targetRpoSeconds: options.targetRpoSeconds,
  });
  const region = options.regionLabel ?? 'standby';
  prometheusMetricsService.setDrLedgerLag(region, measurement.ledgerLag);
  prometheusMetricsService.setDrRpoLagSeconds(region, measurement.rpoLagSeconds);
  return measurement;
}

/**
 * Ledger source backed by the `IngestionCursor.pagingToken` column: Stellar
 * paging tokens encode `ledgerSequence * 2^32 + operationIndex`.
 */
export function createDatabaseLedgerSource(databaseUrl: string, timeoutMs = 5_000): LedgerSource {
  return {
    async latestLedger(): Promise<number> {
      const { Client } = await import('pg');
      const client = new Client({
        connectionString: databaseUrl,
        connectionTimeoutMillis: timeoutMs,
      });
      try {
        await client.connect();
        const result = await client.query(
          `SELECT COALESCE(MAX(FLOOR(("pagingToken"::numeric) / 4294967296)), 0)::text AS ledger
           FROM "IngestionCursor"
           WHERE "pagingToken" ~ '^[0-9]+$'`,
        );
        return Number(result.rows[0]?.ledger ?? 0) || 0;
      } finally {
        await client.end().catch(() => undefined);
      }
    },
  };
}
