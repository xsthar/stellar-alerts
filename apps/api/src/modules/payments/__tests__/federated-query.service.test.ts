import { describe, it, expect, vi, beforeEach } from 'vitest';

const { prismaMock } = vi.hoisted(() => ({
  prismaMock: {
    payment: { findMany: vi.fn() },
    wallet: { findMany: vi.fn() },
    archiveManifest: { findMany: vi.fn() },
  },
}));

vi.mock('../../../lib/prisma', () => ({
  prisma: prismaMock,
  prismaRead: prismaMock,
}));

import {
  FederatedPaymentQueryService,
  monthsBetween,
} from '../federated-query.service';
import type { ParquetPaymentRow, ParquetScanFilter } from '../parquet-reader';

const NOW = new Date('2026-12-20T00:00:00.000Z');
// 90-day retention -> watermark = 2026-09-21T00:00:00.000Z.

function hotRow(id: string, txHash: string, receivedAt: string, opIndex = 0) {
  return {
    id,
    walletId: 'w1',
    txHash,
    opIndex,
    fromAddress: 'GFROM',
    amount: '12.5000000',
    asset: 'XLM',
    assetIssuer: null,
    memo: null,
    receivedAt: new Date(receivedAt),
    createdAt: new Date(receivedAt),
  };
}

function coldRow(
  id: string,
  txHash: string,
  receivedAt: string,
  overrides: Partial<ParquetPaymentRow> = {},
): ParquetPaymentRow {
  return {
    id,
    walletId: 'w1',
    workspaceId: null,
    txHash,
    opIndex: 0,
    fromAddress: 'GFROM',
    amount: '5.0000000',
    asset: 'XLM',
    assetIssuer: null,
    memo: null,
    receivedAt: new Date(receivedAt),
    createdAt: new Date(receivedAt),
    ...overrides,
  };
}

function makeService(readerRows: Record<string, ParquetPaymentRow[]>) {
  const readPartition = vi.fn(async (key: string, _filter: ParquetScanFilter) => ({
    objectKey: key,
    rows: readerRows[key] ?? [],
    scannedColumns: [],
    totalRowsRead: (readerRows[key] ?? []).length,
    prunedRows: 0,
  }));
  const service = new FederatedPaymentQueryService({
    prisma: prismaMock as any,
    now: () => NOW,
    retentionDays: 90,
    parquetReader: { readPartition } as any,
  });
  return { service, readPartition };
}

describe('FederatedPaymentQueryService (#1184)', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    prismaMock.payment.findMany.mockResolvedValue([]);
    prismaMock.wallet.findMany.mockResolvedValue([{ id: 'w1' }]);
    prismaMock.archiveManifest.findMany.mockResolvedValue([]);
  });

  it('routes queries wholly inside the hot window exclusively to PostgreSQL with zero S3 overhead', async () => {
    prismaMock.payment.findMany.mockResolvedValue([
      hotRow('p-hot-1', 'tx-hot-1', '2026-12-01T00:00:00.000Z'),
      hotRow('p-hot-2', 'tx-hot-2', '2026-11-15T00:00:00.000Z'),
    ]);
    const { service, readPartition } = makeService({});

    const page = await service.query(
      { userId: 'user-1' },
      undefined,
      20,
      {
        dateFrom: new Date('2026-10-01T00:00:00.000Z'),
        dateTo: new Date('2026-12-20T00:00:00.000Z'),
      },
    );

    expect(page.meta.source).toBe('hot');
    expect(page.meta.partitionsScanned).toBe(0);
    expect(page.items.map((item) => item.id)).toEqual(['p-hot-1', 'p-hot-2']);
    expect(readPartition).not.toHaveBeenCalled();
    expect(prismaMock.archiveManifest.findMany).not.toHaveBeenCalled();
    expect(prismaMock.payment.findMany).toHaveBeenCalledTimes(1);
    expect(prismaMock.payment.findMany).toHaveBeenCalledWith(
      expect.objectContaining({
        where: expect.objectContaining({
          wallet: { userId: 'user-1' },
          receivedAt: {
            gte: new Date('2026-10-01T00:00:00.000Z'),
            lte: new Date('2026-12-20T00:00:00.000Z'),
          },
        }),
      }),
    );
  });

  it('merges a 180-day cross-boundary range with exact descending order and zero duplicates', async () => {
    // Hot rows in the recent window (>= 2026-09-21).
    prismaMock.payment.findMany.mockResolvedValue([
      hotRow('hot-1', 'tx-dec', '2026-12-10T00:00:00.000Z'),
      hotRow('hot-2', 'tx-boundary', '2026-09-25T00:00:00.000Z', 0),
    ]);
    // Cold rows from archived months (< 2026-09-21), including an overlapping
    // boundary copy of tx-boundary (same txHash + opIndex -> must dedupe) and a
    // second operation of the same txHash (different opIndex -> must survive).
    const june = 'archive/payments/year=2026/month=06/part-a.parquet';
    const aug = 'archive/payments/year=2026/month=08/part-b.parquet';
    prismaMock.archiveManifest.findMany.mockResolvedValue([
      { year: 2026, month: 6, objectKey: june, minRecordAt: new Date('2026-06-25T00:00:00Z'), maxRecordAt: new Date('2026-06-30T00:00:00Z') },
      { year: 2026, month: 8, objectKey: aug, minRecordAt: new Date('2026-08-01T00:00:00Z'), maxRecordAt: new Date('2026-08-31T00:00:00Z') },
      // Non-overlapping partition beyond the cold slice should be pruned without being scanned.
      { year: 2026, month: 10, objectKey: 'archive/payments/year=2026/month=10/part-skip.parquet', minRecordAt: new Date('2026-10-01T00:00:00Z'), maxRecordAt: new Date('2026-10-31T00:00:00Z') },
    ]);
    const { service, readPartition } = makeService({
      [june]: [
        coldRow('cold-1', 'tx-jun', '2026-06-28T00:00:00.000Z'),
        coldRow('cold-dup', 'tx-boundary', '2026-09-20T23:58:00.000Z', { opIndex: 0 }),
        coldRow('cold-op1', 'tx-boundary', '2026-09-20T23:59:00.000Z', { opIndex: 1 }),
      ],
      [aug]: [coldRow('cold-2', 'tx-aug', '2026-08-15T00:00:00.000Z')],
    });

    const page = await service.query(
      { userId: 'user-1' },
      undefined,
      20,
      {
        dateFrom: new Date('2026-06-24T00:00:00.000Z'),
        dateTo: new Date('2026-12-20T00:00:00.000Z'),
      },
    );

    expect(page.meta.source).toBe('federated');
    expect(page.items.map((item) => item.id)).toEqual([
      'hot-1', // 2026-12-10
      'hot-2', // 2026-09-25 op 0 (hot copy wins over cold duplicate)
      'cold-op1', // 2026-09-20 op 1 (distinct opIndex kept)
      'cold-2', // 2026-08-15
      'cold-1', // 2026-06-28
    ]);
    const keys = page.items.map((item) => `${item.txHash}#${item.opIndex}`);
    expect(new Set(keys).size).toBe(keys.length);
    expect(page.meta.duplicateBoundaryRows).toBe(1);
    expect(page.meta.partitionsScanned).toBe(2);
    // Month 10 manifest was pruned by its recorded time bounds, never read.
    expect(readPartition.mock.calls.map(([key]) => key)).toEqual([june, aug]);
    // Hot query is bounded below by the watermark, cold rows are < watermark.
    expect(prismaMock.payment.findMany).toHaveBeenCalledWith(
      expect.objectContaining({
        where: expect.objectContaining({
          receivedAt: {
            gte: new Date('2026-09-21T00:00:00.000Z'),
            lte: new Date('2026-12-20T00:00:00.000Z'),
          },
        }),
      }),
    );
  });

  it('paginates deterministically with a cursor across the merged streams', async () => {
    prismaMock.payment.findMany.mockResolvedValue([
      hotRow('hot-new', 'tx-new', '2026-12-10T00:00:00.000Z'),
      hotRow('hot-old', 'tx-old', '2026-10-01T00:00:00.000Z'),
    ]);
    const key = 'archive/payments/year=2026/month=08/part-b.parquet';
    prismaMock.archiveManifest.findMany.mockResolvedValue([
      { year: 2026, month: 8, objectKey: key, minRecordAt: new Date('2026-08-01T00:00:00Z'), maxRecordAt: new Date('2026-08-31T00:00:00Z') },
    ]);
    const { service } = makeService({
      [key]: [
        coldRow('cold-older', 'tx-cold-1', '2026-08-20T00:00:00.000Z'),
        coldRow('cold-oldest', 'tx-cold-2', '2026-08-01T00:00:00.000Z'),
      ],
    });

    const first = await service.query({ userId: 'user-1' }, undefined, 2, {
      dateFrom: new Date('2026-06-24T00:00:00.000Z'),
      dateTo: new Date('2026-12-20T00:00:00.000Z'),
    });
    expect(first.items.map((item) => item.id)).toEqual(['hot-new', 'hot-old']);
    expect(first.pagination.hasNextPage).toBe(true);
    expect(first.pagination.nextCursor).toBeTruthy();

    // Second page: hot returns nothing earlier than the cursor; cold rows all
    // precede the cursor so they resume in descending order.
    prismaMock.payment.findMany.mockResolvedValueOnce([]);
    prismaMock.archiveManifest.findMany.mockResolvedValueOnce([
      { year: 2026, month: 8, objectKey: key, minRecordAt: new Date('2026-08-01T00:00:00Z'), maxRecordAt: new Date('2026-08-31T00:00:00Z') },
    ]);
    const second = await service.query({ userId: 'user-1' }, undefined, 2, {
      dateFrom: new Date('2026-06-24T00:00:00.000Z'),
      dateTo: new Date('2026-12-20T00:00:00.000Z'),
      cursor: first.pagination.nextCursor,
    });

    expect(second.items.map((item) => item.id)).toEqual(['cold-older', 'cold-oldest']);
    expect(second.pagination.hasNextPage).toBe(false);
  });

  it('pushes the tenant workspaceId and wallet allow-list into every cold Parquet scan', async () => {
    prismaMock.wallet.findMany.mockResolvedValue([{ id: 'w-ws-a' }]);
    prismaMock.payment.findMany.mockResolvedValue([]);
    const key = 'archive/payments/year=2026/month=06/part-a.parquet';
    prismaMock.archiveManifest.findMany.mockResolvedValue([
      { year: 2026, month: 6, objectKey: key, minRecordAt: new Date('2026-06-01T00:00:00Z'), maxRecordAt: new Date('2026-06-30T00:00:00Z') },
    ]);
    const { service, readPartition } = makeService({
      [key]: [
        coldRow('cold-a', 'tx-a', '2026-06-10T00:00:00.000Z', { walletId: 'w-ws-a', workspaceId: 'ws-a' }),
        // A leaked row from another tenant must still be dropped by the service.
        coldRow('cold-b', 'tx-b', '2026-06-11T00:00:00.000Z', { walletId: 'w-ws-b', workspaceId: 'ws-b' }),
      ],
    });

    const page = await service.query(
      { userId: 'user-a', workspaceId: 'ws-a' },
      undefined,
      20,
      {
        dateFrom: new Date('2026-06-01T00:00:00.000Z'),
        dateTo: new Date('2026-12-20T00:00:00.000Z'),
      },
    );

    expect(prismaMock.wallet.findMany).toHaveBeenCalledWith(
      expect.objectContaining({
        where: expect.objectContaining({ userId: 'user-a', workspaceId: 'ws-a' }),
      }),
    );
    expect(readPartition).toHaveBeenCalledWith(
      key,
      expect.objectContaining({ allowedWalletIds: ['w-ws-a'], workspaceId: 'ws-a' }),
    );
    expect(page.items.map((item) => item.id)).toEqual(['cold-a']);
  });

  it('computes inclusive month spans for partition pruning', () => {
    expect(monthsBetween(new Date('2025-11-15T00:00:00Z'), new Date('2026-02-02T00:00:00Z'))).toEqual([
      { year: 2025, month: 11 },
      { year: 2025, month: 12 },
      { year: 2026, month: 1 },
      { year: 2026, month: 2 },
    ]);
  });
});
