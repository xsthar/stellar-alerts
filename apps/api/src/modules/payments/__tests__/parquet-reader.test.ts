import { describe, it, expect } from 'vitest';
import { encodeParquet, type ParquetColumn } from '../../../lib/parquet';
import { sha256Hex, type ArchiveStorage } from '../../../lib/storage';
import { ParquetPaymentReader, paymentRowKey } from '../parquet-reader';

function memoryStorage(): ArchiveStorage & { objects: Map<string, Buffer> } {
  const objects = new Map<string, Buffer>();
  return {
    provider: 'local',
    location: 'memory',
    objects,
    async put(key, body) {
      objects.set(key, body);
    },
    async get(key) {
      const body = objects.get(key);
      if (!body) throw new Error(`missing ${key}`);
      return body;
    },
    async verify(key, expected) {
      const body = objects.get(key);
      return !!body && body.length === expected.size && sha256Hex(body) === expected.sha256Hex;
    },
  };
}

type PaymentFixture = {
  id: string;
  walletId: string;
  workspaceId?: string;
  txHash: string;
  opIndex?: number;
  fromAddress?: string;
  amount?: string;
  asset?: string;
  memo?: string | null;
  receivedAt: Date;
};

async function putParquet(
  storage: ArchiveStorage & { objects: Map<string, Buffer> },
  key: string,
  rows: PaymentFixture[],
  options: { includeWorkspace?: boolean; includeOpIndex?: boolean } = {},
) {
  const columns: ParquetColumn[] = [
    { name: 'id', type: 'STRING', data: rows.map((r) => r.id) },
    { name: 'walletId', type: 'STRING', data: rows.map((r) => r.walletId) },
    ...(options.includeWorkspace
      ? [{ name: 'workspaceId', type: 'STRING', data: rows.map((r) => r.workspaceId ?? null) } as ParquetColumn]
      : []),
    { name: 'txHash', type: 'STRING', data: rows.map((r) => r.txHash) },
    ...(options.includeOpIndex
      ? [{ name: 'opIndex', type: 'INT32', data: rows.map((r) => r.opIndex ?? 0) } as ParquetColumn]
      : []),
    { name: 'fromAddress', type: 'STRING', data: rows.map((r) => r.fromAddress ?? 'GFROM') },
    { name: 'amount', type: 'STRING', data: rows.map((r) => r.amount ?? '10.0000000') },
    { name: 'asset', type: 'STRING', data: rows.map((r) => r.asset ?? 'XLM') },
    { name: 'assetIssuer', type: 'STRING', data: rows.map(() => null) },
    { name: 'memo', type: 'STRING', data: rows.map((r) => r.memo ?? null) },
    { name: 'receivedAt', type: 'TIMESTAMP', data: rows.map((r) => r.receivedAt) },
    { name: 'createdAt', type: 'TIMESTAMP', data: rows.map((r) => r.receivedAt) },
  ];
  const body = await encodeParquet(columns, { dataset: 'payments' });
  await storage.put(key, body, { sha256Hex: sha256Hex(body) });
  return key;
}

describe('ParquetPaymentReader', () => {
  it('reads archived legacy payment partitions and defaults opIndex to 0', async () => {
    const storage = memoryStorage();
    const key = await putParquet(
      storage,
      'archive/payments/year=2026/month=06/part-a.parquet',
      [
        { id: 'p1', walletId: 'w1', txHash: 'tx1', receivedAt: new Date('2026-06-10T00:00:00Z') },
        { id: 'p2', walletId: 'w2', txHash: 'tx2', receivedAt: new Date('2026-06-11T00:00:00Z') },
      ],
    );

    const reader = new ParquetPaymentReader({ storage });
    const result = await reader.readPartition(key, { allowedWalletIds: ['w1', 'w2'] });

    expect(result.rows).toHaveLength(2);
    expect(result.rows[0]).toMatchObject({
      id: 'p1',
      walletId: 'w1',
      txHash: 'tx1',
      opIndex: 0,
      amount: '10.0000000',
      asset: 'XLM',
    });
    expect(result.rows[0].receivedAt.toISOString()).toBe('2026-06-10T00:00:00.000Z');
    expect(result.scannedColumns).not.toContain('workspaceId');
    expect(result.scannedColumns).not.toContain('opIndex');
    expect(result.prunedRows).toBe(0);
  });

  it('pushes workspaceId, wallet allow-list, asset and date predicates into the scan', async () => {
    const storage = memoryStorage();
    const key = await putParquet(
      storage,
      'archive/payments/year=2026/month=08/part-b.parquet',
      [
        { id: 'p1', walletId: 'w1', workspaceId: 'ws-a', txHash: 'tx1', asset: 'USDC', memo: 'invoice-42', receivedAt: new Date('2026-08-05T00:00:00Z') },
        { id: 'p2', walletId: 'w2', workspaceId: 'ws-b', txHash: 'tx2', asset: 'USDC', memo: 'invoice-42', receivedAt: new Date('2026-08-06T00:00:00Z') },
        { id: 'p3', walletId: 'w1', workspaceId: 'ws-a', txHash: 'tx3', asset: 'XLM', memo: 'invoice-42', receivedAt: new Date('2026-08-07T00:00:00Z') },
        { id: 'p4', walletId: 'w1', workspaceId: 'ws-a', txHash: 'tx4', asset: 'USDC', memo: 'invoice-42', receivedAt: new Date('2026-10-07T00:00:00Z') },
        { id: 'p5', walletId: 'w1', workspaceId: 'ws-a', txHash: 'tx5', asset: 'USDC', memo: 'other', receivedAt: new Date('2026-08-08T00:00:00Z') },
      ],
      { includeWorkspace: true },
    );

    const reader = new ParquetPaymentReader({ storage });
    const result = await reader.readPartition(key, {
      allowedWalletIds: ['w1'],
      workspaceId: 'ws-a',
      asset: 'USDC',
      memo: 'INVOICE',
      dateFrom: new Date('2026-08-01T00:00:00Z'),
      dateTo: new Date('2026-08-31T23:59:59Z'),
    });

    expect(result.rows.map((row) => row.id)).toEqual(['p1']);
    expect(result.scannedColumns).toContain('workspaceId');
    expect(result.prunedRows).toBeGreaterThan(0);
  });

  it('returns nothing when the wallet allow-list is empty (tenant isolation)', async () => {
    const storage = memoryStorage();
    const key = await putParquet(storage, 'k.parquet', [
      { id: 'p1', walletId: 'w1', txHash: 'tx1', receivedAt: new Date('2026-06-10T00:00:00Z') },
    ]);
    const reader = new ParquetPaymentReader({ storage });

    const result = await reader.readPartition(key, { allowedWalletIds: [] });

    expect(result.rows).toEqual([]);
    expect(result.totalRowsRead).toBe(0);
  });

  it('keeps operation index distinct in the dedupe key', () => {
    expect(paymentRowKey({ txHash: 'abc', opIndex: 0 })).toBe('abc#0');
    expect(paymentRowKey({ txHash: 'abc', opIndex: 2 })).toBe('abc#2');
    expect(paymentRowKey({ txHash: 'abc' })).toBe('abc#0');
  });
});
