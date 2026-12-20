/**
 * Cold-tier Parquet reader for payments (#1184).
 *
 * Reads Snappy-compressed Parquet partitions written by the archival worker
 * (`apps/api/src/workers/archival.worker.ts`) back into typed payment rows.
 *
 * Predicate pushdown:
 *  - Projection pushdown: only the requested columns are decoded.
 *  - Row-group / page pruning: wallet, workspace and asset predicates are
 *    passed to hyparquet's filter planner, which skips row groups whose column
 *    statistics cannot match.
 *  - Partition pruning: callers only hand the reader manifests overlapping the
 *    requested time window.
 */
import type { ArchiveStorage } from '../../lib/storage';

/** `hyparquet` is ESM-only; load through a native dynamic import for CJS builds. */
const nativeImport = new Function('specifier', 'return import(specifier)') as (
  specifier: string,
) => Promise<any>;

let hyparquetPromise: Promise<any> | null = null;
function loadHyparquet(): Promise<any> {
  if (!hyparquetPromise) {
    hyparquetPromise = (async () => {
      try {
        return await import('hyparquet');
      } catch {
        // Node 20 cannot require() an ES module from the compiled CommonJS build.
        return nativeImport('hyparquet');
      }
    })();
  }
  return hyparquetPromise;
}

const PAYMENT_COLUMNS = [
  'id',
  'walletId',
  'workspaceId',
  'txHash',
  'opIndex',
  'fromAddress',
  'amount',
  'asset',
  'assetIssuer',
  'memo',
  'receivedAt',
  'createdAt',
] as const;

export interface ParquetPaymentRow {
  id: string;
  walletId: string;
  workspaceId?: string | null;
  txHash: string;
  /** Operation index within the transaction. Archived legacy files default to 0. */
  opIndex: number;
  fromAddress: string;
  /** Decimal string preserving full stroop precision. */
  amount: string;
  asset: string;
  assetIssuer: string | null;
  memo: string | null;
  receivedAt: Date;
  createdAt: Date;
}

export interface ParquetScanFilter {
  /** Tenant scope: rows must belong to one of these wallets. */
  allowedWalletIds: string[];
  /** Tenant scope: when supplied it is pushed into the Parquet row-group filter. */
  workspaceId?: string;
  walletId?: string;
  asset?: string;
  memo?: string;
  dateFrom?: Date;
  dateTo?: Date;
}

export interface ParquetScanResult {
  objectKey: string;
  rows: ParquetPaymentRow[];
  /** Columns actually decoded after projection pushdown. */
  scannedColumns: string[];
  totalRowsRead: number;
  prunedRows: number;
}

export type ParquetObjectReader = (
  file: ArrayBuffer,
  options: {
    columns: string[];
    filter?: Record<string, unknown>;
  },
) => Promise<Array<Record<string, unknown>>>;

export interface ParquetPaymentReaderOptions {
  storage?: ArchiveStorage;
  /** Injectable decoder used by tests. Defaults to hyparquet. */
  readObjects?: ParquetObjectReader;
}

async function defaultReadObjects(
  file: ArrayBuffer,
  options: { columns: string[]; filter?: Record<string, unknown> },
): Promise<Array<Record<string, unknown>>> {
  const { parquetReadObjects } = await loadHyparquet();
  const asyncBuffer = {
    byteLength: file.byteLength,
    slice: (start: number, end?: number) => file.slice(start, end),
  };
  const rows = await parquetReadObjects({
    file: asyncBuffer,
    columns: options.columns,
    filter: options.filter as any,
    usePageIndex: true,
    useBloomFilters: true,
  });
  return rows as Array<Record<string, unknown>>;
}

function normalizeDate(value: unknown): Date {
  if (value instanceof Date) return value;
  if (typeof value === 'number' || typeof value === 'bigint') return new Date(Number(value));
  if (typeof value === 'string') return new Date(value);
  return new Date(0);
}

function normalizeRow(raw: Record<string, unknown>): ParquetPaymentRow {
  const opIndexRaw = raw.opIndex;
  const opIndex =
    typeof opIndexRaw === 'number'
      ? opIndexRaw
      : typeof opIndexRaw === 'bigint'
        ? Number(opIndexRaw)
        : Number.parseInt(String(opIndexRaw ?? '0'), 10) || 0;

  return {
    id: String(raw.id ?? ''),
    walletId: String(raw.walletId ?? ''),
    workspaceId: raw.workspaceId == null ? null : String(raw.workspaceId),
    txHash: String(raw.txHash ?? ''),
    opIndex,
    fromAddress: String(raw.fromAddress ?? ''),
    amount: raw.amount == null ? '0' : String(raw.amount),
    asset: String(raw.asset ?? ''),
    assetIssuer: raw.assetIssuer == null ? null : String(raw.assetIssuer),
    memo: raw.memo == null ? null : String(raw.memo),
    receivedAt: normalizeDate(raw.receivedAt),
    createdAt: normalizeDate(raw.createdAt),
  };
}

/** Stable boundary dedupe key: `txHash + opIndex`. */
export function paymentRowKey(row: { txHash: string; opIndex?: number | null }): string {
  return `${row.txHash}#${row.opIndex ?? 0}`;
}

export class ParquetPaymentReader {
  private storage?: ArchiveStorage;
  private readonly readObjects: ParquetObjectReader;

  constructor(options: ParquetPaymentReaderOptions = {}) {
    this.storage = options.storage;
    this.readObjects = options.readObjects ?? defaultReadObjects;
  }

  private getStorage(): ArchiveStorage {
    if (!this.storage) {
      // Lazy require keeps storage/env config out of module import time.
      const { createArchiveStorage } = require('../../lib/storage') as typeof import('../../lib/storage');
      this.storage = createArchiveStorage();
    }
    return this.storage;
  }

  /**
   * Reads one archived payment Parquet partition and returns rows matching the
   * tenant + query predicates.
   */
  async readPartition(objectKey: string, filter: ParquetScanFilter): Promise<ParquetScanResult> {
    if (filter.allowedWalletIds.length === 0) {
      return { objectKey, rows: [], scannedColumns: [], totalRowsRead: 0, prunedRows: 0 };
    }

    const storage = this.getStorage();
    if (typeof storage.get !== 'function') {
      throw new Error(`Archive storage provider "${storage.provider}" does not support reads`);
    }
    const buffer = await storage.get(objectKey);
    const arrayBuffer = buffer.buffer.slice(
      buffer.byteOffset,
      buffer.byteOffset + buffer.byteLength,
    ) as ArrayBuffer;

    const { parquetMetadata, parquetSchema } = await loadHyparquet();
    const metadata = parquetMetadata(arrayBuffer);
    const schemaTree = parquetSchema(metadata);
    const availableColumns = collectLeafNames(schemaTree);
    const decodedColumns = PAYMENT_COLUMNS.filter((column) => availableColumns.has(column));

    // Predicate pushdown: equality/in-list filters let hyparquet skip row
    // groups using column statistics (min/max / bloom filters).
    const predicates: Record<string, unknown>[] = [];
    const walletIds = filter.walletId
      ? filter.allowedWalletIds.filter((id) => id === filter.walletId)
      : filter.allowedWalletIds;
    if (walletIds.length === 0) {
      return { objectKey, rows: [], scannedColumns: decodedColumns, totalRowsRead: 0, prunedRows: 0 };
    }
    if (availableColumns.has('walletId')) {
      predicates.push({ walletId: walletIds.length === 1 ? { $eq: walletIds[0] } : { $in: walletIds } });
    }
    if (filter.workspaceId && availableColumns.has('workspaceId')) {
      predicates.push({ workspaceId: { $eq: filter.workspaceId } });
    }
    if (filter.asset && availableColumns.has('asset')) {
      predicates.push({ asset: { $eq: filter.asset } });
    }
    const pushdownFilter = predicates.length === 0 ? undefined : predicates.length === 1 ? predicates[0] : { $and: predicates };

    const rawRows = await this.readObjects(arrayBuffer, {
      columns: decodedColumns,
      filter: pushdownFilter,
    });

    const allowed = new Set(walletIds);
    const memoNeedle = filter.memo?.toLowerCase();
    const rows: ParquetPaymentRow[] = [];
    for (const raw of rawRows) {
      const row = normalizeRow(raw);
      // Defence in depth: re-check tenant scope even after pushdown.
      if (!allowed.has(row.walletId)) continue;
      if (filter.workspaceId && row.workspaceId != null && row.workspaceId !== filter.workspaceId) continue;
      if (filter.asset && row.asset !== filter.asset) continue;
      if (memoNeedle && !(row.memo ?? '').toLowerCase().includes(memoNeedle)) continue;
      if (filter.dateFrom && row.receivedAt.getTime() < filter.dateFrom.getTime()) continue;
      if (filter.dateTo && row.receivedAt.getTime() > filter.dateTo.getTime()) continue;
      rows.push(row);
    }

    return {
      objectKey,
      rows,
      scannedColumns: decodedColumns,
      totalRowsRead: rawRows.length,
      prunedRows: rawRows.length - rows.length,
    };
  }
}

function collectLeafNames(node: any, names: Set<string> = new Set()): Set<string> {
  if (!node) return names;
  if (Array.isArray(node.children) && node.children.length > 0) {
    for (const child of node.children) collectLeafNames(child, names);
    return names;
  }
  const name = node.element?.name ?? node.name ?? node.path?.[node.path.length - 1];
  if (typeof name === 'string') names.add(name);
  return names;
}

export const parquetPaymentReader = new ParquetPaymentReader();
