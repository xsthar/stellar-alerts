/**
 * FederatedPaymentQueryService (#1184)
 *
 * Unifies recent hot-tier PostgreSQL payments with archived cold-tier S3
 * Parquet partitions behind one cursor-paginated, deterministic query API.
 *
 * Routing rules:
 *  - Date ranges wholly inside the hot window (receivedAt >= watermark) go to
 *    PostgreSQL only — no S3/Parquet work is performed.
 *  - Ranges that reach before the watermark are split at the watermark. Hot
 *    rows come from PostgreSQL, cold rows are streamed from the Parquet
 *    partitions of the months overlapping the cold range, then both streams
 *    are deduplicated by `txHash + opIndex` and merge-sorted by
 *    `(receivedAt DESC, id DESC)`.
 *  - Every cold scan carries the tenant scope (`workspaceId` when present and
 *    the workspace/user wallet allow-list) as a pushed-down predicate.
 */
import { prismaRead } from '../../lib/prisma';
import { createLogger } from '../../lib/logger';
import { createArchiveStorage, type ArchiveStorage } from '../../lib/storage';
import {
  ParquetPaymentReader,
  paymentRowKey,
  type ParquetPaymentRow,
  type ParquetScanFilter,
} from './parquet-reader';

const log = createLogger({ module: 'FederatedPaymentQuery' });

const DAY_MS = 24 * 60 * 60 * 1000;
const DEFAULT_RETENTION_DAYS = 90;

export type FederatedPaymentSortField = 'receivedAt' | 'amount' | 'asset';
export type FederatedSortOrder = 'asc' | 'desc';

export interface FederatedPaymentFilters {
  asset?: string;
  memo?: string;
  dateFrom?: Date;
  dateTo?: Date;
  cursor?: string;
  sortBy?: FederatedPaymentSortField;
  sortOrder?: FederatedSortOrder;
}

export interface FederatedQueryScope {
  userId: string;
  workspaceId?: string;
}

export interface FederatedPayment {
  id: string;
  walletId: string;
  txHash: string;
  opIndex: number;
  fromAddress: string;
  amount: string;
  asset: string;
  assetIssuer: string | null;
  memo: string | null;
  receivedAt: Date;
  createdAt: Date;
  source?: 'hot' | 'cold';
}

export interface FederatedPaymentPage {
  items: FederatedPayment[];
  pagination: { limit: number; nextCursor?: string; hasNextPage: boolean };
  meta: {
    source: 'hot' | 'federated';
    watermark: string;
    hotCount: number;
    coldCount: number;
    duplicateBoundaryRows: number;
    partitionsScanned: number;
  };
}

export interface FederatedQueryDeps {
  /** Override for tests; defaults to the real prismaRead client. */
  prisma?: Pick<typeof prismaRead, 'payment' | 'wallet' | 'archiveManifest'>;
  storage?: ArchiveStorage;
  parquetReader?: ParquetPaymentReader;
  retentionDays?: number;
  now?: () => Date;
}

// ---------------------------------------------------------------------------
// Cursor helpers — wire-compatible with `encodePaymentCursor` in
// payments.service.ts (base64url JSON `{ receivedAt, id }`).
// ---------------------------------------------------------------------------

export function encodeFederatedCursor(item: { id: string; receivedAt: Date }): string {
  return Buffer.from(
    JSON.stringify({ receivedAt: item.receivedAt.toISOString(), id: item.id }),
  ).toString('base64url');
}

export function decodeFederatedCursor(cursor: string): { receivedAt: Date; id: string } {
  return decodePaymentCursorCompat(cursor);
}

function decodePaymentCursorCompat(cursor: string): { receivedAt: Date; id: string } {
  let payload: any;
  try {
    payload = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8'));
  } catch {
    throw new Error('Invalid payment cursor');
  }
  if (
    !payload ||
    typeof payload.receivedAt !== 'string' ||
    typeof payload.id !== 'string' ||
    Number.isNaN(Date.parse(payload.receivedAt))
  ) {
    throw new Error('Invalid payment cursor');
  }
  return { receivedAt: new Date(payload.receivedAt), id: payload.id };
}

function compareDesc(a: { receivedAt: Date; id: string }, b: { receivedAt: Date; id: string }): number {
  const diff = b.receivedAt.getTime() - a.receivedAt.getTime();
  if (diff !== 0) return diff;
  return b.id < a.id ? -1 : b.id > a.id ? 1 : 0;
}

function compareAsc(a: { receivedAt: Date; id: string }, b: { receivedAt: Date; id: string }): number {
  return -compareDesc(a, b);
}

function monthKey(year: number, month: number): string {
  return `${year}-${String(month).padStart(2, '0')}`;
}

/** Months overlapping [from, to], inclusive. */
export function monthsBetween(from: Date, to: Date): Array<{ year: number; month: number }> {
  const months: Array<{ year: number; month: number }> = [];
  let year = from.getUTCFullYear();
  let month = from.getUTCMonth() + 1;
  const endYear = to.getUTCFullYear();
  const endMonth = to.getUTCMonth() + 1;
  while (year < endYear || (year === endYear && month <= endMonth)) {
    months.push({ year, month });
    month += 1;
    if (month > 12) {
      month = 1;
      year += 1;
    }
  }
  return months;
}

export class FederatedPaymentQueryService {
  private readonly prisma: Pick<typeof prismaRead, 'payment' | 'wallet' | 'archiveManifest'>;
  private readonly storage?: ArchiveStorage;
  private readonly reader: ParquetPaymentReader;
  private readonly retentionDays: number;
  private readonly now: () => Date;

  constructor(deps: FederatedQueryDeps = {}) {
    this.prisma = deps.prisma ?? (prismaRead as unknown as Pick<typeof prismaRead, 'payment' | 'wallet' | 'archiveManifest'>);
    this.storage = deps.storage;
    this.reader =
      deps.parquetReader ?? new ParquetPaymentReader({ storage: deps.storage });
    this.retentionDays =
      deps.retentionDays ??
      (Number.parseInt(process.env.ARCHIVE_RETENTION_DAYS ?? '', 10) || DEFAULT_RETENTION_DAYS);
    this.now = deps.now ?? (() => new Date());
  }

  /** Boundary between hot PostgreSQL rows and cold archived rows. */
  getWatermark(now: Date = this.now()): Date {
    return new Date(now.getTime() - this.retentionDays * DAY_MS);
  }

  async query(
    scope: FederatedQueryScope,
    walletId: string | undefined,
    limit: number,
    filters: FederatedPaymentFilters = {},
  ): Promise<FederatedPaymentPage> {
    const watermark = this.getWatermark();
    const upperBound = filters.dateTo ? new Date(filters.dateTo) : undefined;
    const lowerBound = filters.dateFrom ? new Date(filters.dateFrom) : undefined;

    // Hot-only fast path: range starts inside the hot window (or has no lower
    // bound) and never reaches into the cold tier. Zero S3/Parquet overhead.
    const hotOnly =
      (!lowerBound || lowerBound.getTime() >= watermark.getTime()) &&
      (!upperBound || upperBound.getTime() >= watermark.getTime());

    if (hotOnly) {
      const page = await this.queryHot(scope, walletId, limit, filters);
      return {
        ...page,
        meta: {
          source: 'hot',
          watermark: watermark.toISOString(),
          hotCount: page.items.length,
          coldCount: 0,
          duplicateBoundaryRows: 0,
          partitionsScanned: 0,
        },
      };
    }

    const sortOrder = filters.sortOrder ?? 'desc';
    const cursor = filters.cursor ? decodePaymentCursorCompat(filters.cursor) : undefined;
    const coldFrom = lowerBound ?? new Date(0);
    const coldTo = upperBound && upperBound.getTime() < watermark.getTime() ? upperBound : watermark;
    const hotFrom =
      lowerBound && lowerBound.getTime() > watermark.getTime() ? lowerBound : watermark;
    const hotTo = upperBound;

    // Resolve the tenant's wallet allow-list once; it scopes both hot SQL and
    // the cold Parquet predicate pushdown.
    const walletRows = await this.prisma.wallet.findMany({
      where: {
        userId: scope.userId,
        ...(scope.workspaceId ? { workspaceId: scope.workspaceId } : {}),
        ...(walletId ? { id: walletId } : {}),
      },
      select: { id: true },
    });
    const allowedWalletIds = walletRows.map((row) => row.id);

    const hasHotSlice = !hotTo || hotFrom.getTime() <= hotTo.getTime();
    const [hotRows, coldResult] = await Promise.all([
      hasHotSlice
        ? this.queryHotRows(scope, walletId, limit + 1, {
            ...filters,
            dateFrom: hotFrom,
            dateTo: hotTo,
            cursor: cursor ? filters.cursor : undefined,
          })
        : Promise.resolve([]),
      this.queryCold({
        allowedWalletIds,
        workspaceId: scope.workspaceId,
        walletId,
        filters,
        coldFrom,
        coldTo,
        cursor,
        limit: limit + 1,
        watermark,
      }),
    ]);

    // Dedupe boundary rows by `txHash + opIndex`; hot PostgreSQL rows win.
    const hotKeys = new Set(hotRows.map((row) => paymentRowKey(row)));
    const coldRows = coldResult.rows.filter((row) => !hotKeys.has(paymentRowKey(row)));
    const duplicateBoundaryRows =
      coldResult.rows.length - coldRows.length;

    const combined: FederatedPayment[] = [
      ...hotRows.map((row) => ({ ...row, source: 'hot' as const })),
      ...coldRows.map((row) => ({ ...row, source: 'cold' as const })),
    ];

    const comparator = sortOrder === 'asc' ? compareAsc : compareDesc;
    combined.sort(comparator);

    // Final safety dedupe (e.g. duplicate parquet parts from a retried archive).
    const seen = new Set<string>();
    const unique: FederatedPayment[] = [];
    for (const row of combined) {
      const key = paymentRowKey(row);
      if (seen.has(key)) continue;
      seen.add(key);
      unique.push(row);
    }

    const hasNextPage = unique.length > limit;
    const items = hasNextPage ? unique.slice(0, limit) : unique;
    const nextCursor =
      hasNextPage && items.length > 0
        ? encodeFederatedCursor(items[items.length - 1])
        : undefined;

    return {
      items,
      pagination: { limit, nextCursor, hasNextPage },
      meta: {
        source: 'federated',
        watermark: watermark.toISOString(),
        hotCount: hotRows.length,
        coldCount: coldRows.length,
        duplicateBoundaryRows,
        partitionsScanned: coldResult.partitionsScanned,
      },
    };
  }

  private async queryHot(
    scope: FederatedQueryScope,
    walletId: string | undefined,
    limit: number,
    filters: FederatedPaymentFilters,
  ): Promise<{
    items: FederatedPayment[];
    pagination: { limit: number; nextCursor?: string; hasNextPage: boolean };
  }> {
    const rows = await this.queryHotRows(scope, walletId, limit + 1, filters);
    const hasNextPage = rows.length > limit;
    const items = hasNextPage ? rows.slice(0, limit) : rows;
    const nextCursor =
      hasNextPage && items.length > 0
        ? encodeFederatedCursor(items[items.length - 1])
        : undefined;
    return { items, pagination: { limit, nextCursor, hasNextPage } };
  }

  private async queryHotRows(
    scope: FederatedQueryScope,
    walletId: string | undefined,
    take: number,
    filters: FederatedPaymentFilters,
  ): Promise<FederatedPayment[]> {
    const where: any = walletId
      ? { walletId, wallet: { userId: scope.userId, ...(scope.workspaceId ? { workspaceId: scope.workspaceId } : {}) } }
      : { wallet: { userId: scope.userId, ...(scope.workspaceId ? { workspaceId: scope.workspaceId } : {}) } };

    if (filters.asset) where.asset = filters.asset;
    if (filters.memo) where.memo = { contains: filters.memo, mode: 'insensitive' };
    if (filters.dateFrom || filters.dateTo) {
      where.receivedAt = {
        ...(filters.dateFrom ? { gte: filters.dateFrom } : {}),
        ...(filters.dateTo ? { lte: filters.dateTo } : {}),
      };
    }

    const sortBy = filters.sortBy ?? 'receivedAt';
    const sortOrder = filters.sortOrder ?? 'desc';

    if (filters.cursor) {
      const { receivedAt, id } = decodePaymentCursorCompat(filters.cursor);
      const cursorWhere = {
        OR: [
          { receivedAt: { lt: receivedAt } },
          { receivedAt, id: { lt: id } },
        ],
      };
      if (where.receivedAt) {
        where.AND = [{ receivedAt: where.receivedAt }, cursorWhere];
        delete where.receivedAt;
      } else {
        Object.assign(where, cursorWhere);
      }
    }

    const rows = await this.prisma.payment.findMany({
      where,
      orderBy: [{ [sortBy]: sortOrder }, { id: sortOrder }],
      take,
    });

    return rows.map((row: any) => ({
      id: row.id,
      walletId: row.walletId,
      txHash: row.txHash,
      opIndex: Number(row.opIndex ?? 0),
      fromAddress: row.fromAddress,
      amount: row.amount?.toString() ?? '0',
      asset: row.asset,
      assetIssuer: row.assetIssuer ?? null,
      memo: row.memo ?? null,
      receivedAt: row.receivedAt instanceof Date ? row.receivedAt : new Date(row.receivedAt),
      createdAt: row.createdAt instanceof Date ? row.createdAt : new Date(row.createdAt),
    }));
  }

  private async queryCold(params: {
    allowedWalletIds: string[];
    workspaceId?: string;
    walletId?: string;
    filters: FederatedPaymentFilters;
    coldFrom: Date;
    coldTo: Date;
    cursor?: { receivedAt: Date; id: string };
    limit: number;
    watermark: Date;
  }): Promise<{ rows: ParquetPaymentRow[]; partitionsScanned: number }> {
    const { allowedWalletIds, workspaceId, walletId, filters, coldFrom, coldTo, cursor } = params;
    if (allowedWalletIds.length === 0) return { rows: [], partitionsScanned: 0 };

    const months = monthsBetween(coldFrom, coldTo);
    const manifests = await this.prisma.archiveManifest.findMany({
      where: {
        dataset: 'payments',
        ...(months.length > 0
          ? { OR: months.map(({ year, month }) => ({ year, month })) }
          : {}),
      },
      orderBy: [{ year: 'asc' }, { month: 'asc' }],
    });

    const scanFilter: ParquetScanFilter = {
      allowedWalletIds,
      workspaceId,
      walletId,
      asset: filters.asset,
      memo: filters.memo,
      dateFrom: coldFrom,
      dateTo: coldTo,
    };

    const coldRows: ParquetPaymentRow[] = [];
    let partitionsScanned = 0;

    for (const manifest of manifests as Array<any>) {
      // Partition pruning: skip manifests whose recorded time bounds fall
      // entirely outside the cold slice.
      if (manifest.minRecordAt && new Date(manifest.minRecordAt).getTime() > coldTo.getTime()) continue;
      if (manifest.maxRecordAt && new Date(manifest.maxRecordAt).getTime() < coldFrom.getTime()) continue;

      const result = await this.reader.readPartition(manifest.objectKey, scanFilter);
      partitionsScanned += 1;
      for (const row of result.rows) {
        // Defence in depth: never trust a reader to skip the tenant predicate.
        if (!allowedWalletIds.includes(row.walletId)) continue;
        if (workspaceId && row.workspaceId != null && row.workspaceId !== workspaceId) continue;
        if (row.receivedAt.getTime() >= params.watermark.getTime()) continue;
        if (cursor) {
          const afterCursor =
            row.receivedAt.getTime() < cursor.receivedAt.getTime() ||
            (row.receivedAt.getTime() === cursor.receivedAt.getTime() && row.id < cursor.id);
          if (!afterCursor) continue;
        }
        coldRows.push(row);
      }
    }

    const sortOrder = filters.sortOrder ?? 'desc';
    coldRows.sort(sortOrder === 'asc' ? compareAsc : compareDesc);
    log.debug(
      { partitionsScanned, coldRows: coldRows.length, workspaceId },
      'Cold-tier federated scan finished',
    );
    return { rows: coldRows.slice(0, params.limit), partitionsScanned };
  }
}

export function createFederatedPaymentQueryService(options: { storage?: ArchiveStorage } = {}): FederatedPaymentQueryService {
  const storage = options.storage ?? createArchiveStorage();
  return new FederatedPaymentQueryService({ storage });
}

export const federatedPaymentQueryService = new FederatedPaymentQueryService();
