import { reconcileSettlement } from '../modules/merchant/checkout-correlation.service';
import { isValidEd25519PublicKey } from '@stellar-alerts/shared';
import { env } from '../config/env';
import { prisma, connectWithRetry } from '../lib/prisma';
import { stellar, decodeHorizonAsset, parseSacTransferEvent, formatTokenAmount } from '../lib/stellar';
import { enqueuePaymentAlert, startAlertSpillover } from '../lib/queue';
import { publishPaymentEvent } from '../lib/realtime';
import {
  getSorobanLatestLedger,
  loadContractRegistry,
  getActiveContractIds,
  parseSorobanTransferEvent,
  routeEventToUsers,
  getSacMetadata,
} from '../lib/soroban';
import { contractRouter } from '../lib/contract-router';
import { withWalletLock } from '../lib/lock';
import { distributedLockManager } from '../lib/redlock';
import { shouldAlert, PaymentContext } from '../lib/rules-engine';
import { evaluateAlertRules, evaluateAndDispatch, AlertRuleRecord, NormalizedPaymentEvent } from '../lib/alert-rule-evaluator';
import { MemoryMonitor, MemorySnapshot } from '../utils/memory-monitor';
import { appendPaymentChecksum } from '../services/checksumChain.service';
import { createLogger } from '../lib/logger';
import { outboxService } from '../modules/outbox/outbox.service';
import { velocityAnomalyDetector } from '../modules/security/velocity-detector';
import {
  addressPoisoningDetector,
  type AddressPoisoningCheckResult,
} from '../modules/security/address-poisoning.service';
import { amlRiskScorer } from '../modules/security/aml-risk.service';
import { threatIntelService } from '../modules/secops/threat-intel.service';
import { WorkerLifecycleManager } from '../lib/worker-lifecycle';
import { getDiagnosticProfiler } from '../lib/diagnostic-profiler';
import { startTelemetry, shutdownTelemetry } from '../lib/telemetry';
import { startWorkerMetricsServer, stopWorkerMetricsServer } from '../lib/worker-metrics-server';
import { trace, SpanStatusCode, TraceFlags } from '@opentelemetry/api';
import { FullJitterBackoff } from './watcher/stream-reconnect';
import { runTrustlineSentinelPass } from '../modules/stellar/trustline-sentinel.service';
import { runManageDataSentinelPass } from '../modules/stellar/manage-data-sentinel';
import { runSponsorshipSentinelPass } from '../modules/stellar/sponsorship-sentinel';
import { runAssetIssuerSentinelPass } from '../modules/stellar/asset-issuer-sentinel';
import { timeSeriesRollupEngine } from '../modules/analytics/timeseries-rollup';
import { sequencePreconditionWatcher } from '../modules/stellar/sequence-watcher.service';
import { anchorLifecycleWatcher } from '../modules/stellar/anchor-watcher.service';
import { stateSnapshotManager } from '../modules/watcher/snapshot.service';
import { deduplicationPipeline } from '../lib/deduplicator';
import { allowanceSentinelService } from '../modules/soroban/allowance-sentinel.service';
import { flashLoanDetector } from '../modules/soroban/flash-loan-detector';
import { contractGovernanceSentinel } from '../modules/soroban/governance-sentinel.service';
import { mevArbitrageDetector, type LedgerSwap } from '../modules/soroban/mev-detector';
import { prngGrindingDetector, type PrngInvocationRecord } from '../modules/soroban/prng-grinding-detector';
import { feeBumpSentinel, type HorizonFeeBumpRecord } from '../modules/stellar/feebump-sentinel';
import { resourceSaturationProfiler, type ProfileInput } from '../modules/soroban/resource-profiler';
import { footprintContentionAnalyzer } from '../modules/soroban/footprint-contention.ingestion';
import type { LedgerInput as FootprintLedgerInput } from '../modules/soroban/footprint-contention.service';
import { classicAmmWatcher, type HorizonLiquidityPoolOperation } from '../modules/stellar/classic-amm.service';
import { createSacParityNormalizer, type ParityRecord } from '../modules/soroban/sac-parity-normalizer';
import { stellarNetwork } from '../config/network';
import { SignerWatcher, RedisSignerSnapshotStore } from '../modules/stellar/signer-watcher.service';
import { MonitoredAddressRegistry } from '../lib/radix-index';
import { scanLedgerOperations, operationMask } from '../lib/xdr-wasm';
import { getRedisClient } from '../lib/redis';
import {
  CursorHandoverCoordinator,
  CursorRollbackError,
  FencingError,
} from '../modules/watcher/cursor-coordinator';

export const watcherLifecycle = new WorkerLifecycleManager({
  workerName: 'WatcherWorker',
  drainTimeoutMs: 5_000,
  maxInFlight: 20,
  autoRegisterSignals: true,
});
import {
  BOUNDED_BACKFILL_LIMIT,
  buildCursorGapClearedUpdate,
  buildCursorGapUpdate,
  buildCursorOutageUpdate,
  buildCursorSuccessUpdate,
  ledgerSeqFromPagingToken,
  detectLedgerGap,
} from '../lib/cursor-recovery';
import {
  HorizonOperationRecord,
  isHorizonPayment,
  isHorizonCreateAccount,
  getHorizonPagingToken,
  getHorizonTxHash,
} from '../types/horizon';
import { asEnrichedSorobanEvents, type EnrichedSorobanEvent } from '../types/soroban-event';
import { isPingMessage } from '../types/ipc';
import { extractFilterRules } from '../types/notification-preference';
import type { AmlRiskAssessment, AmlTransactionEdge } from '@stellar-alerts/shared';
import { muxedPayloadFieldsForPayment } from './muxed-normalizer';
import { checkIncomingPaymentMemo } from '../modules/stellar/sep29-memo-guard.service';
import { traceCallGraph, type CallGraphTraceResult } from '../lib/soroban/call-graph-tracer';
import { xdr as stellarXdr } from 'stellar-sdk';

const tracer = trace.getTracer('watcher-worker');

/**
 * Compact in-memory index of every monitored wallet address (#radix-index).
 * Refreshed from the DB each poll; `has()` is allocation-free so it is safe on
 * the per-operation hot path.
 */
export const monitoredAddresses = new MonitoredAddressRegistry();

/** Baselines live in Redis so a restart/rollout doesn't blind the watcher to changes made while it was down. */
const signerWatcher = new SignerWatcher({ store: new RedisSignerSnapshotStore(getRedisClient()) });

/**
 * Highest ledger durably persisted by this node. Fed to the handover
 * coordinator as the cursor it commits after each fully successful pass.
 */
let ledgerWatermark = 0;

/** Set when WATCHER_HANDOVER_ENABLED=true; null means single-node mode (always ingesting). */
export let cursorCoordinator: CursorHandoverCoordinator | null = null;

export function noteProcessedLedger(pagingToken: string | null | undefined): void {
  const ledger = ledgerSeqFromPagingToken(pagingToken);
  if (ledger !== null && ledger > ledgerWatermark) ledgerWatermark = ledger;
}

/** Latest closed ledger on the network, or null if Horizon can't be reached. */
async function getHeadLedger(): Promise<number | null> {
  try {
    const page = await stellar.server.ledgers().order('desc').limit(1).call();
    const sequence = Number((page.records[0] as { sequence?: number | string } | undefined)?.sequence);
    return Number.isFinite(sequence) && sequence > 0 ? sequence : null;
  } catch {
    return null;
  }
}

/** Rebuilds the monitored-address index from the wallets loaded by a poll. */
export function syncMonitoredAddresses(wallets: ReadonlyArray<{ publicKey: string }>) {
  return monitoredAddresses.replaceAll(
    (function* () {
      for (const wallet of wallets) yield wallet.publicKey;
    })(),
    wallets.length,
  );
}

/**
 * Loads the incoming payment edges for an address so the AML scorer can walk
 * the transaction graph backwards (#928).
 *
 * Only payments received by a wallet whose public key is `address` count as
 * incoming edges; a plain counterparty address with no wallet on this
 * deployment yields no edges. The query is bounded so a busy wallet cannot
 * turn one risk evaluation into an unbounded scan.
 */
async function loadIncomingAmlEdges(address: string): Promise<AmlTransactionEdge[]> {
  const wallets = await prisma.wallet.findMany({
    where: { publicKey: address },
    select: { id: true },
  });
  if (wallets.length === 0) return [];

  const payments = await prisma.payment.findMany({
    where: {
      walletId: { in: wallets.map((wallet) => wallet.id) },
      fromAddress: { not: '' },
    },
    select: { fromAddress: true },
    orderBy: { receivedAt: 'desc' },
    take: 200,
  });

  return payments.map((payment) => ({ from: payment.fromAddress, to: address }));
}


let memoryMonitor: MemoryMonitor | null = null;

const log = createLogger({ module: 'WatcherWorker' });

/**
 * #1165: since Protocol 23 a classic payment and the Stellar Asset Contract
 * event it emits are one movement. Shared by every wallet this worker processes.
 */
const sacParityNormalizer = createSacParityNormalizer(stellarNetwork.networkPassphrase);

/**
 * Replies to the supervisor's IPC pings so the worker is not considered
 * frozen and killed (see workers/supervisor.ts heartbeat logic).
 */
function registerSupervisorHeartbeat() {
  if (process.send) {
    process.on('message', (message: any) => {
      if (message === 'ping' || message?.type === 'ping') {
        process.send?.({ type: 'pong', pid: process.pid });
      }
    });
  }
}

export async function processPaymentRecord(
  wallet: { id: string; publicKey: string; userId?: string; workspaceId?: string | null },
  record: HorizonOperationRecord,
  options: { skipGapCheck?: boolean } = {}
) {
  return tracer.startActiveSpan('watcher.processPaymentRecord', async (span) => {
    // Undoes the parity sighting if this record fails, so the other layer can still deliver it.
    let releaseParity: (() => void) | undefined;
    try {
      const txHash: string = getHorizonTxHash(record);
      const recordId = (record as any).id;
      const operationIndex = recordId ? parseInt(String(recordId).split('-')[1] || '0', 10) : 0;

      // Check deduplication before any processing to avoid duplicate alerts across replicas
      const deduplicationResult = wallet.workspaceId ? null : await deduplicationPipeline.checkAndMarkDuplicate(
        txHash,
        operationIndex,
      );

      if (deduplicationResult?.isDuplicate) {
        log.debug(
          { txHash, operationIndex, bloomHit: deduplicationResult.bloomFilterHit },
          '🔄 Skipping duplicate transaction (already processing by another replica)',
        );
        span.end();
        return;
      }

      let amount: string | undefined;
      let asset: string = "XLM";
      let assetIssuer: string | null = null;
      let fromAddress: string = '';
      // Receiving side of the operation; used by the threat-intel exposure check.
      let toAddress: string = wallet.publicKey;
      let memo: string | null = null;
      const receivedAt: Date = new Date(record.created_at || Date.now());

      if (isHorizonPayment(record)) {
        const decodedAsset = decodeHorizonAsset(record);
        amount = record.amount;
        asset = decodedAsset.assetCode;
        assetIssuer = decodedAsset.assetIssuer;
        fromAddress = record.from || '';
        toAddress = record.to || wallet.publicKey;
        memo = record.memo || null;
      } else if (isHorizonCreateAccount(record)) {
        amount = record.starting_balance;
        asset = "XLM";
        assetIssuer = null;
        fromAddress = record.funder || "";
        toAddress = record.account || wallet.publicKey;
      } else {
        const sacTransfer = parseSacTransferEvent(record);
        if (!sacTransfer) {
          span.end();
          return;
        }

        let decimals = 7;
        let symbol = sacTransfer.assetCode ?? sacTransfer.contractId ?? "Unknown";

        if (sacTransfer.contractId) {
          try {
            const meta = await getSacMetadata(sacTransfer.contractId);
            if (meta) {
              decimals = meta.decimals;
              symbol = meta.symbol || symbol;
            }
          } catch (err: any) {
            console.warn(`[WatcherWorker] Error resolving SAC metadata for ${sacTransfer.contractId}:`, err?.message);
          }
        }

        amount = formatTokenAmount(sacTransfer.rawAmount, decimals);
        asset = symbol;
        assetIssuer = sacTransfer.assetIssuer;
        fromAddress = sacTransfer.from;
        toAddress = sacTransfer.to || wallet.publicKey;
      }

      if (!amount || !txHash) {
        span.end();
        return;
      }

      // A classic payment and its SAC bridge event are the same movement: alert once per wallet.
      // Fail open: the gate only ever suppresses a proven duplicate.
      try {
        const parity = await sacParityNormalizer.admit(record as unknown as ParityRecord, wallet.id);
        releaseParity = parity.release;
        if (!parity.admit) {
          log.debug({ txHash, walletId: wallet.id, reason: parity.reason }, '🔁 Skipping SAC/classic duplicate of an already-seen transfer');
          span.setAttribute('payment.parityDuplicate', true);
          span.end();
          return;
        }
      } catch (parityErr: unknown) {
        log.warn({ txHash, err: parityErr instanceof Error ? parityErr.message : String(parityErr) }, 'SAC parity check failed; processing record anyway');
      }

      span.setAttribute('payment.txHash', txHash);
      span.setAttribute('payment.walletId', wallet.id);
      span.setAttribute('payment.asset', asset);
      // Sub-microsecond radix lookup: is the counterparty also one of our monitored wallets?
      span.setAttribute('payment.fromMonitored', monitoredAddresses.has(fromAddress));

      const pagingToken = getHorizonPagingToken(record);
      const existing = await prisma.payment.findFirst({ where: { txHash, walletId: wallet.id } });
      let payment: { id: string } | null = existing;
      let isNewPayment = false;
      let shouldSendAlert = true;
      let alertRules: AlertRuleRecord[] = [];

      if (!existing && wallet.userId) {
        alertRules = await prisma.alertRule.findMany({
          where: { userId: wallet.userId },
        }) as unknown as AlertRuleRecord[];

        if (alertRules.length > 0) {
          const event: NormalizedPaymentEvent = {
            paymentId: '',
            txHash,
            walletId: wallet.id,
            userId: wallet.userId,
            amount: Number(amount),
            asset,
            assetIssuer,
            fromAddress,
            memo,
            receivedAt: receivedAt.toISOString(),
          };

          shouldSendAlert = evaluateAlertRules(alertRules, event).length > 0;
        } else {
          const notifyPrefs = await prisma.notificationPreference.findUnique({
            where: { userId: wallet.userId },
          });

          if ((notifyPrefs as any)?.filterRules) {
            const paymentContext: PaymentContext = {
              amount: Number(amount),
              asset,
              fromAddress,
              memo,
            };

            shouldSendAlert = shouldAlert((notifyPrefs as any)?.filterRules, paymentContext);

            if (!shouldSendAlert) {
              console.log(
                `[WatcherWorker] 🔕 Payment filtered by rules for wallet (${wallet.publicKey.substring(
                  0,
                  8
                )}...): ${amount} ${asset}`
              );
            }
          }
        }
      }

      let settlementMemo = null;
      if (pagingToken && wallet.workspaceId && isHorizonPayment(record) && record.to === wallet.publicKey) {
        const intent = await prisma.expectedSettlement.findFirst({
          where: { walletId: wallet.id, workspaceId: wallet.workspaceId, asset, issuer: assetIssuer ?? '' },
          select: { id: true },
        });
        if (intent) {
          settlementMemo = record.memo_type
            ? { memo: record.memo, type: record.memo_type }
            : await stellar.getTransactionMemo(txHash);
        }
      }

      const transactionResult = await withWalletLock(
        wallet.id,
        () => prisma.$transaction(async (tx) => {
          const inserted = await tx.payment.createMany({
            data: [{
              walletId: wallet.id,
              txHash,
              fromAddress,
              amount: Number(amount),
              asset,
              assetIssuer,
              memo,
              receivedAt,
            }],
            skipDuplicates: true,
          });
          const persistedPayment = await tx.payment.findFirst({ where: { txHash, walletId: wallet.id } });

          if (!persistedPayment) {
            throw new Error(`Payment ${txHash} was not available after its transactional insert`);
          }

          const settlement = pagingToken && settlementMemo?.memo
            ? await reconcileSettlement(tx, {
              pagingToken, walletId: wallet.id, asset, assetIssuer,
              amount, receivedAt, memo: settlementMemo.memo, memoType: settlementMemo.type ?? 'none',
            })
            : null;
          const eventPayload = {
            paymentId: persistedPayment.id,
            txHash,
            walletId: wallet.id,
            amount,
            asset,
            assetIssuer,
            fromAddress,
            receivedAt: receivedAt.toISOString(),
          };
          if (inserted.count > 0) {
            await outboxService.record(tx, [
              ...(shouldSendAlert
                ? [{ eventType: 'payment.alert' as const, aggregateId: persistedPayment.id, payload: eventPayload }]
                : []),
              { eventType: 'payment.realtime' as const, aggregateId: persistedPayment.id, payload: eventPayload },
            ]);
          }
          if (settlement) {
            await outboxService.record(tx, [{
              eventType: 'settlement.realtime',
              aggregateId: `${wallet.id}-${pagingToken}`,
              payload: { ...eventPayload, settlement, severity: 'priority' in settlement ? 'high' : 'medium' },
            }]);
          }

          let cursorGap = { hasGap: false, ledgerDelta: 0 };
          if (pagingToken) {
            if (options.skipGapCheck) {
              const currentPagingToken =
                (await tx.ingestionCursor.findUnique({ where: { walletId: wallet.id } }))?.pagingToken ?? null;
              if (currentPagingToken === null || isPagingTokenAtLeast(pagingToken, currentPagingToken)) {
                await tx.ingestionCursor.upsert({
                  where: { walletId: wallet.id },
                  create: { walletId: wallet.id, pagingToken },
                  update: { pagingToken, ...buildCursorSuccessUpdate() },
                });
              }
            } else {
              const previousPagingToken =
                (await tx.ingestionCursor.findUnique({ where: { walletId: wallet.id } }))?.pagingToken ?? null;
              const cursorCanAdvance =
                previousPagingToken === null || isPagingTokenAtLeast(pagingToken, previousPagingToken);
              cursorGap = detectLedgerGap(previousPagingToken, pagingToken);

              if (cursorCanAdvance) {
                await tx.ingestionCursor.upsert({
                  where: { walletId: wallet.id },
                  create: { walletId: wallet.id, pagingToken },
                  update: {
                    pagingToken,
                    ...(cursorGap.hasGap
                      ? buildCursorGapUpdate(cursorGap.ledgerDelta)
                      : buildCursorSuccessUpdate()),
                  },
                });
              }
            }
          }

          return {
            payment: persistedPayment,
            isNewPayment: inserted.count > 0,
            gap: cursorGap,
          };
        }),
        { retryCount: 3, retryDelayMs: 100 },
      );
      if (transactionResult === null) {
        throw new Error(`Could not acquire wallet processing lock for ${wallet.id}`);
      }
      payment = transactionResult.payment;
      isNewPayment = transactionResult.isNewPayment;
      const { gap } = transactionResult;
      noteProcessedLedger(pagingToken);

      if (!payment) {
        throw new Error(`Payment ${txHash} was not available after its transactional insert`);
      }

      if (isNewPayment && memo) {
        // Link the on-chain leg to a registered SEP-24 / SEP-31 anchor transfer.
        // Best-effort: anchor correlation must never block payment ingestion.
        try {
          await anchorLifecycleWatcher.correlatePayment({
            txHash,
            from: fromAddress,
            to: isHorizonPayment(record) ? record.to : wallet.publicKey,
            memo,
            memoType: (record as { memo_type?: string }).memo_type,
            userId: wallet.userId,
          });
        } catch (err: unknown) {
          log.warn(`[WatcherWorker] Anchor correlation failed for ${txHash}: ${err instanceof Error ? err.message : String(err)}`);
        }
      }

      if (isNewPayment && payment) {
        timeSeriesRollupEngine.record({
          amount,
          asset,
          assetIssuer,
          fromAddress,
          receivedAt,
        });

        // Best-effort, non-throwing by design (see services/checksumChain.service.ts):
        // a checksum-chain bug must never block real payment ingestion/alerting.
        await appendPaymentChecksum({
          id: payment.id,
          txHash,
          walletId: wallet.id,
          fromAddress,
          amount: Number(amount),
          asset,
          assetIssuer,
          memo,
          receivedAt,
        });

        // Automated Phishing & Address-Poisoning Lookalike Dust Detector (#994)
        let poisoningResult: AddressPoisoningCheckResult | null = null;
        try {
          poisoningResult = await addressPoisoningDetector.evaluateIncomingPayment({
            walletId: wallet.id,
            walletPublicKey: wallet.publicKey,
            userId: wallet.userId,
            paymentId: payment.id,
            txHash,
            fromAddress,
            amount: Number(amount),
            asset,
            timestamp: receivedAt.getTime(),
          });
          if (poisoningResult.isPoisoning) {
            span.setAttribute('security.addressPoisoning', true);
          }
        } catch (poisonErr: unknown) {
          log.warn(
            { err: poisonErr instanceof Error ? poisonErr.message : String(poisonErr), txHash },
            'Address-poisoning detection evaluation skipped',
          );
        }

        if (wallet.userId) {
          const realtimePayment = poisoningResult?.isPoisoning
            ? {
                ...payment,
                isQuarantined: true,
                securityWarning: poisoningResult.securityWarning,
              }
            : payment;
          await publishPaymentEvent(wallet.userId, realtimePayment);
        }

        // Dynamic Anomaly Detection for Flash Account Draining and Velocity Spikes (#931)
        try {
          await velocityAnomalyDetector.recordOutgoingTransfer({
            accountId: fromAddress || wallet.publicKey,
            amount: Number(amount),
            txHash,
            asset,
            walletId: wallet.id,
            userId: wallet.userId,
            timestamp: receivedAt.getTime(),
          });
        } catch (velErr: any) {
          log.warn({ err: velErr?.message, txHash }, 'Velocity anomaly detection evaluation skipped');
        }

        // AML risk scoring (#928): evaluate the counterparty against the local
        // flagged-address list over a two-hop graph. Skipped entirely when no
        // addresses are configured, so the default path stays I/O-free.
        let amlRisk: AmlRiskAssessment | null = null;
        let amlCritical = false;
        if (fromAddress && amlRiskScorer.hasFlaggedAddresses()) {
          try {
            amlRisk = await amlRiskScorer.evaluateWithEdgeLoader(
              fromAddress,
              loadIncomingAmlEdges,
            );
            amlCritical = amlRiskScorer.shouldTriggerCritical(amlRisk);
          } catch (amlErr: any) {
            log.warn(
              { err: amlErr?.message, txHash, fromAddress },
              'AML risk evaluation skipped',
            );
          }
        }

        const alertJobPayload = {
          paymentId: payment.id,
          txHash,
          walletId: wallet.id,
          amount,
          asset,
          assetIssuer,
          fromAddress,
          receivedAt: receivedAt.toISOString(),
          ...(amlRisk ? { amlRisk } : {}),
          // Critical AML findings jump the normal priority lane.
          ...(amlCritical ? { severity: 'critical' } : {}),
        };

        if (amlCritical && amlRisk) {
          log.warn(
            {
              txHash,
              fromAddress,
              score: amlRisk.score,
              hops: amlRisk.hops,
              match: amlRisk.matches[0]?.category,
            },
            '🚨 AML critical risk on incoming payment source',
          );
          span.setAttribute('payment.amlRiskScore', amlRisk.score);
          span.setAttribute('payment.amlRiskLevel', amlRisk.level);
        }

        // Persisted AlertRule records take priority when a user has any
        // configured (see lib/alert-rule-evaluator.ts): only a matching
        // rule enqueues a notification job, and duplicate delivery of the
        // same payment event is a no-op. Users with no AlertRule rows keep
        // the legacy NotificationPreference.filterRules gate (or, absent
        // that too, the historical "always alert" default) unchanged.
        let dispatched = false;
        let usedAlertRules = false;

        if (wallet.userId) {
          if (alertRules.length > 0) {
            usedAlertRules = true;
            const event: NormalizedPaymentEvent = {
              paymentId: payment.id,
              txHash,
              walletId: wallet.id,
              userId: wallet.userId,
              amount: Number(amount),
              asset,
              assetIssuer,
              fromAddress,
              memo,
              receivedAt: receivedAt.toISOString(),
            };

            const result = await evaluateAndDispatch(event, {
              findRules: async () => alertRules as unknown as AlertRuleRecord[],
              hasDispatched: async (paymentId) =>
                Boolean(await prisma.alertRuleDispatchLog.findUnique({ where: { paymentId } })),
              recordDispatch: async (paymentId, matchedRuleIds) => {
                await prisma.alertRuleDispatchLog.create({
                  data: { paymentId, matchedRuleIds },
                });
              },
              enqueueAlert: async () => enqueuePaymentAlert(alertJobPayload),
            });

            dispatched = result.enqueued;
            span.setAttribute('payment.matchedAlertRules', result.matchedRuleIds.length);

            if (result.matchedRuleIds.length === 0) {
              log.info(
                `[WatcherWorker] 🔕 No active AlertRule matched for wallet (${wallet.publicKey.substring(
                  0,
                  8
                )}...): ${amount} ${asset}`
              );
            }
          }
        }

        if (!usedAlertRules) {
          let shouldSendAlert = true;

          if (wallet.userId) {
            const notifyPrefs = await prisma.notificationPreference.findUnique({
              where: { userId: wallet.userId },
            });

            if ((notifyPrefs as any)?.filterRules) {
              const paymentContext: PaymentContext = {
                amount: Number(amount),
                asset,
                fromAddress,
                memo,
              };

              shouldSendAlert = shouldAlert((notifyPrefs as any)?.filterRules, paymentContext);

              if (!shouldSendAlert) {
                log.info(
                  `[WatcherWorker] 🔕 Payment filtered by rules for wallet (${wallet.publicKey.substring(
                    0,
                    8
                  )}...): ${amount} ${asset}`
                );
              }
            }
          }

          if (shouldSendAlert) {
            await enqueuePaymentAlert(alertJobPayload);
            dispatched = true;
          }
        }

        // A critical AML finding is a compliance escalation, not a user
        // preference: deliver it even when alert rules / filter rules would
        // otherwise suppress the payment.
        if (amlCritical && !dispatched) {
          await enqueuePaymentAlert(alertJobPayload);
          dispatched = true;
        }

        span.setAttribute('payment.enqueued', dispatched);

        // Threat-intel feed exposure (#1159): O(1) Redis set lookups for both
        // counterparties in one round trip; skipped when Redis is not
        // connected. Best-effort: it must never block ingestion.
        try {
          const threatMatches = await threatIntelService.checkPaymentExposure({
            walletId: wallet.id,
            walletPublicKey: wallet.publicKey,
            paymentId: payment.id,
            txHash,
            fromAddress,
            toAddress,
            amount,
            asset,
            assetIssuer,
            receivedAt,
          });
          if (threatMatches.length > 0) {
            span.setAttribute('security.threatIntelMatches', threatMatches.length);
          }
        } catch (threatErr: unknown) {
          log.warn(
            { err: threatErr instanceof Error ? threatErr.message : String(threatErr), txHash },
            'Threat-intel exposure check skipped',
          );
        }
      }

      if (gap.hasGap) {
        log.warn({ walletId: wallet.id, ledgerDelta: gap.ledgerDelta }, '⚠️ Ledger gap detected in ingestion cursor');
        span.setAttribute('cursor.gapDetected', true);
        span.setAttribute('cursor.gapLedgerDelta', gap.ledgerDelta);
        await recoverFromLedgerGap(wallet);
      }

      span.setStatus({ code: SpanStatusCode.OK });
    } catch (err) {
      releaseParity?.();
      span.setStatus({ code: SpanStatusCode.ERROR, message: String(err) });
      throw err;
    } finally {
      span.end();
    }
  });
}

function isPagingTokenAtLeast(candidate: string, current: string): boolean {
  if (!/^\d+$/.test(candidate) || !/^\d+$/.test(current)) return candidate === current;
  return BigInt(candidate) >= BigInt(current);
}

// Number of operations pulled from Horizon per cursor page
const CURSOR_PAGE_SIZE = 50;

// Upper bound on pages walked in a single catch-up pass, so a long outage
// cannot stall the catch-up run indefinitely
const MAX_CATCHUP_PAGES = 20;

/**
 * Persists the wallet's latest processed paging token. Unless
 * `skipGapCheck` is set (used internally while a bounded backfill is
 * already recovering from a previously detected gap), compares the new
 * token's ledger sequence against the currently persisted one and flags an
 * abnormally large jump as a ledger gap (see lib/cursor-recovery.ts) —
 * surfaced both to the caller (who triggers bounded backfill) and on the
 * IngestionCursor row itself for operator visibility.
 */
export async function saveCursor(
  walletId: string,
  pagingToken: string,
  options: { skipGapCheck?: boolean; previousPagingToken?: string | null } = {},
) {
  if (options.skipGapCheck) {
    await prisma.ingestionCursor.upsert({
      where: { walletId },
      create: { walletId, pagingToken },
      update: { pagingToken, ...buildCursorSuccessUpdate() },
    });
    return { hasGap: false, ledgerDelta: 0 };
  }

  // Callers that already track the wallet's in-flight cursor (the
  // catch-up/SSE loops) pass it explicitly to avoid a redundant read; other
  // callers (e.g. a bare processPaymentRecord() call) fall back to reading
  // the currently persisted token.
  const previousPagingToken =
    options.previousPagingToken !== undefined
      ? options.previousPagingToken
      : (await prisma.ingestionCursor.findUnique({ where: { walletId } }))?.pagingToken ?? null;

  const gap = detectLedgerGap(previousPagingToken, pagingToken);

  await prisma.ingestionCursor.upsert({
    where: { walletId },
    create: { walletId, pagingToken },
    update: {
      pagingToken,
      ...(gap.hasGap ? buildCursorGapUpdate(gap.ledgerDelta) : buildCursorSuccessUpdate()),
    },
  });

  if (gap.hasGap) {
    log.warn({ walletId, ledgerDelta: gap.ledgerDelta }, '⚠️ Ledger gap detected in ingestion cursor');
  }

  return gap;
}

/**
 * Recovers from a detected ledger gap with a bounded backfill: reprocesses
 * the most recent `BOUNDED_BACKFILL_LIMIT` payments for the wallet (rather
 * than an unbounded replay of unknown gap size), then clears the
 * gap_detected status. Already-recorded payments within that window are
 * skipped via the same duplicate-protected insert path as normal ingestion.
 */
async function recoverFromLedgerGap(wallet: { id: string; publicKey: string; userId?: string; workspaceId?: string | null }) {
  log.warn(
    { walletId: wallet.id, publicKey: wallet.publicKey.substring(0, 8), limit: BOUNDED_BACKFILL_LIMIT },
    '🩹 Running bounded backfill to recover from detected ledger gap',
  );

  const recent = await stellar.getRecentPayments(wallet.publicKey, BOUNDED_BACKFILL_LIMIT);
  const ascending = [...recent].reverse();

  for (const record of ascending) {
    await processPaymentRecord(wallet, record, { skipGapCheck: true });
  }

  await prisma.ingestionCursor.update({
    where: { walletId: wallet.id },
    data: buildCursorGapClearedUpdate(),
  });

  log.info(
    { walletId: wallet.id, recovered: ascending.length },
    '✅ Bounded backfill complete, ingestion cursor gap cleared',
  );
}

/**
 * Returns the persisted paging token for a wallet, creating the cursor record
 * on first sight. A fresh cursor is seeded from the wallet's latest Horizon
 * paging token so that registering a wallet does not replay its whole history.
 */
export async function ensureCursor(wallet: {
  id: string;
  publicKey: string;
}): Promise<string> {
  const existing = await prisma.ingestionCursor.findUnique({
    where: { walletId: wallet.id },
  });
  if (existing) return existing.pagingToken;

  const pagingToken = await stellar.getLatestPagingToken(wallet.publicKey);
  const cursor = await prisma.ingestionCursor.upsert({
    where: { walletId: wallet.id },
    create: { walletId: wallet.id, pagingToken },
    update: {},
  });
  log.info(
    { walletPublicKey: wallet.publicKey.substring(0, 8), pagingToken },
    '🔖 Ensured ingestion cursor'
  );
  return cursor.pagingToken;
}

export async function processWalletPayments(wallet: { id: string; publicKey: string; userId?: string; workspaceId?: string | null }) {
  return tracer.startActiveSpan('watcher.processWalletPayments', async (span) => {
    try {
      if (!wallet.publicKey || !isValidEd25519PublicKey(wallet.publicKey)) {
        log.warn(`[WatcherWorker] Skipping invalid public key checksum: "${wallet.publicKey}"`);
        span.setStatus({ code: SpanStatusCode.OK });
        span.end();
        return;
      }

      span.setAttribute('wallet.id', wallet.id);
      span.setAttribute('wallet.publicKey', wallet.publicKey);

      let cursor = await ensureCursor(wallet);

      for (let page = 0; page < MAX_CATCHUP_PAGES; page++) {
        const result = await stellar.getPaymentsSinceResult(wallet.publicKey, cursor, CURSOR_PAGE_SIZE);

        if (result.allNodesFailed) {
          // Provider outage: every Horizon failover node errored. Record it
          // on the cursor for operator visibility and stop this pass without
          // advancing the cursor — the next poll retries from the same
          // point, so no data is lost once Horizon recovers.
          const currentCursor = await prisma.ingestionCursor.findUnique({ where: { walletId: wallet.id } });
          await prisma.ingestionCursor.update({
            where: { walletId: wallet.id },
            data: buildCursorOutageUpdate(result.lastError || 'All Horizon nodes unreachable', currentCursor?.consecutiveFailures ?? 0),
          });
          log.warn(
            `[WatcherWorker] Provider outage for ${wallet.publicKey.substring(0, 8)}...: ${result.lastError}. Will retry next poll.`,
          );
          span.setStatus({ code: SpanStatusCode.OK });
          span.end();
          return;
        }

        const records = result.records;
        if (records.length === 0) {
          await prisma.ingestionCursor.update({
            where: { walletId: wallet.id },
            data: buildCursorSuccessUpdate(),
          });
          span.setStatus({ code: SpanStatusCode.OK });
          span.end();
          return;
        }

        for (const record of records) {
          await processPaymentRecord(wallet, record);
          const token = getHorizonPagingToken(record);
          if (token) {
            cursor = token;
          }
        }

        if (records.length < CURSOR_PAGE_SIZE) {
          span.setStatus({ code: SpanStatusCode.OK });
          span.end();
          return;
        }
      }

      log.warn(
        `[WatcherWorker] Catch-up page limit reached for ${wallet.publicKey.substring(0, 8)}..., resuming next poll from ${cursor}`,
      );
      span.setStatus({ code: SpanStatusCode.OK });
      span.end();
    } catch (err) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: String(err) });
      span.end();
      throw err;
    }
  });
}

export const handleStreamRecord = processPaymentRecord;

export type StreamHandlerOptions = {
  onmessage: (record: HorizonOperationRecord) => Promise<void>;
  onerror: (error: Error | unknown) => void;
};

export type StreamConnector = (
  cursor: string,
  handlers: StreamHandlerOptions
) => () => void;

export type StartHorizonSSEStreamOptions = {
  connector?: StreamConnector;
  reconnectDelayMs?: number;
  maxReconnectAttempts?: number;
  maxReconnectDelayMs?: number;
  maxQueuedMessages?: number;
  heartbeatTimeoutMs?: number;
  /** Injectable RNG for the Full Jitter backoff (#726) — tests pass a fixed generator for determinism. */
  reconnectRandom?: () => number;
};

export const streamMetrics = {
  reconnects: 0,
  heartbeatTimeouts: 0,
  messagesProcessed: 0,
  backpressureDropped: 0,
};

export async function startHorizonSSEStream(
  wallet: { id: string; publicKey: string; userId?: string; workspaceId?: string | null },
  options: StartHorizonSSEStreamOptions = {}
): Promise<() => void> {
  return tracer.startActiveSpan('watcher.startHorizonSSEStream', async (span) => {
    let isClosed = false;
    let currentClose: (() => void) | null = null;
    let heartbeatTimeout: NodeJS.Timeout | null = null;
    let reconnectTimeout: NodeJS.Timeout | null = null;

    const noopClose = () => {};

    if (!wallet.publicKey || !isValidEd25519PublicKey(wallet.publicKey)) {
      span.setStatus({ code: SpanStatusCode.ERROR, message: 'Invalid public key' });
      span.end();
      return noopClose;
    }

    // Coordinate with peer worker replicas via distributed locking (#744)
    const lock = await distributedLockManager.acquireWalletLock(wallet.id);
    if (!lock) {
      log.info(
        `[WatcherStream] 🔒 Distributed lock for wallet ${wallet.publicKey.substring(0, 8)}... (${wallet.id}) held by peer replica. Skipping stream.`
      );
      span.setStatus({ code: SpanStatusCode.OK });
      span.end();
      return noopClose;
    }

    const reconnectDelay = options.reconnectDelayMs ?? 1000;
    const maxReconnectDelay = options.maxReconnectDelayMs ?? reconnectDelay * 30;
    const maxQueuedMessages = options.maxQueuedMessages ?? 50;

    // Decorrelated Full Jitter backoff (#726): bounds the reconnect delay at
    // maxReconnectDelay and randomizes it within [0, min(ceiling, base*2^n)]
    // so hundreds of streams dropped by the same Horizon outage don't all
    // retry on the same clock tick and re-trigger 429 rate limiting.
    const backoff = new FullJitterBackoff({
      baseMs: reconnectDelay,
      ceilingMs: maxReconnectDelay,
      maxAttempts: options.maxReconnectAttempts ?? Infinity,
      random: options.reconnectRandom,
    });

    // Bounded backpressure: process messages one at a time in arrival order so a
    // slow consumer (e.g. a slow DB write) never lets concurrent handler calls pile
    // up. Once maxQueuedMessages are waiting behind the in-flight one, further
    // messages are dropped (and counted) rather than buffered without limit.
    let queueLength = 0;
    let streamGeneration = 0;
    let processingChain: Promise<void> = Promise.resolve();
    const enqueueMessage = (task: () => Promise<void>, generation: number): Promise<void> => {
      if (queueLength >= maxQueuedMessages) {
        streamMetrics.backpressureDropped++;
        log.warn(`[WatcherStream] ⚠️ Backpressure limit reached (${maxQueuedMessages}); dropping message for ${wallet.publicKey.substring(0, 8)}...`);
        if (generation === streamGeneration && !isClosed) {
          restartFromPersistedCursor(generation);
        }
        return Promise.resolve();
      }
      queueLength++;
      const run = processingChain
        .then(async () => {
          if (!isClosed) await task();
        })
        .catch((err: unknown) => {
          const errMsg = err instanceof Error ? err.message : String(err);
          log.error(`[WatcherStream] Error processing queued message: ${errMsg}`);
          restartFromPersistedCursor(generation);
        })
        .finally(() => {
          queueLength--;
        });
      processingChain = run;
      return run;
    };

    const defaultConnector: StreamConnector = (cursor, handlers) => {
      return stellar.multiNode.streamPaymentsMultiNode(
        wallet.publicKey,
        cursor,
        (record) => handlers.onmessage(record),
      );
    };

    const connector = options.connector ?? defaultConnector;

    const cleanupCurrent = () => {
      if (heartbeatTimeout) {
        clearTimeout(heartbeatTimeout);
        heartbeatTimeout = null;
      }
      if (reconnectTimeout) {
        clearTimeout(reconnectTimeout);
        reconnectTimeout = null;
      }
      if (currentClose) {
        try {
          currentClose();
        } catch {}
        currentClose = null;
      }
    };

    const restartFromPersistedCursor = (generation: number) => {
      if (isClosed || generation !== streamGeneration) return;
      streamGeneration++;
      cleanupCurrent();
      reconnectTimeout = setTimeout(() => {
        void connect();
      }, reconnectDelay);
    };

    const heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? 30_000;

    const resetHeartbeat = () => {
      if (heartbeatTimeout) clearTimeout(heartbeatTimeout);
      heartbeatTimeout = setTimeout(() => {
        streamMetrics.heartbeatTimeouts++;
        streamMetrics.reconnects++;
        log.warn(`[WatcherStream] ⚠️ Heartbeat timeout (${heartbeatTimeoutMs}ms) for ${wallet.publicKey.substring(0, 8)}... Reconnecting...`);
        connect();
      }, heartbeatTimeoutMs);
    };

    const connect = async () => {
      if (isClosed) return;
      cleanupCurrent();

      try {
        const cursor = await ensureCursor(wallet);
        resetHeartbeat();
        const connectionGeneration = streamGeneration;

        const handlers: StreamHandlerOptions = {
          onmessage: async (record: HorizonOperationRecord) => {
            resetHeartbeat();
            backoff.reset();
            console.log(`[WatcherStream] ⚡ Live SSE stream message received: ${record.type}`);
            await enqueueMessage(async () => {
              await processPaymentRecord(wallet, record);
              streamMetrics.messagesProcessed++;
            }, connectionGeneration);
          },
          onerror: (error: Error | unknown) => {
            const errMsg = error instanceof Error ? error.message : String(error);
            console.error(`[WatcherStream] SSE stream error for ${wallet.publicKey.substring(0, 8)}...:`, errMsg);
            cleanupCurrent();
            if (isClosed) return;
            const delay = backoff.onFailure();
            if (delay !== null) {
              streamMetrics.reconnects++;
              reconnectTimeout = setTimeout(() => {
                connect();
              }, delay);
            }
          },
        };

        currentClose = connector(cursor, handlers);
      } catch (err: unknown) {
        const errMsg = err instanceof Error ? err.message : String(err);
        console.error(`[WatcherStream] Failed to open SSE stream: ${errMsg}`);
        const delay = !isClosed ? backoff.onFailure() : null;
        if (delay !== null) {
          streamMetrics.reconnects++;
          reconnectTimeout = setTimeout(() => {
            void connect();
          }, delay);
        }
      }
    };

    try {
      await connect();
      span.setStatus({ code: SpanStatusCode.OK });
      span.end();
    } catch (err: unknown) {
      const errMsg = err instanceof Error ? err.message : String(err);
      span.setStatus({ code: SpanStatusCode.ERROR, message: errMsg });
      span.end();
    }

    return () => {
      isClosed = true;
      cleanupCurrent();
      void distributedLockManager.releaseWalletLock(wallet.id);
    };
  });
}

/**
 * Logs the reason, stops the memory monitor's own timer, and exits the
 * process so the supervisor (workers/supervisor.ts) respawns it fresh with
 * a clean heap — a controlled exit chosen before the OS OOM-kills the
 * process mid-request, not an uncontrolled crash.
 */
export function gracefulRestart(reason: string, snapshot: MemorySnapshot): void {
  log.error(
    `[WatcherWorker] 💥 Initiating graceful restart: ${reason} ` +
      `(heap ${(snapshot.usageRatio * 100).toFixed(1)}%, ${Math.round(snapshot.heapUsed / 1024 / 1024)}MB used)`,
  );
  memoryMonitor?.stop();
  // setImmediate gives the error log above a turn of the event loop to
  // flush to stdout/stderr before the process exits.
  setImmediate(() => process.exit(1));
}

export function startMemoryMonitor(): MemoryMonitor {
  const monitor = new MemoryMonitor({
    onCleanup: (snapshot, gcRan) => {
      log.warn(
        `[WatcherWorker] Heap cleanup pass ${gcRan ? "ran" : "skipped (start with --expose-gc to enable it)"} ` +
          `at ${(snapshot.usageRatio * 100).toFixed(1)}% usage.`,
      );
    },
    onRestartRequired: (snapshot) => gracefulRestart("sustained high heap usage", snapshot),
  });
  monitor.start();
  memoryMonitor = monitor;
  return monitor;
}

/**
 * Concurrently processes wallets using a bounded worker pool to prevent starvation (#309).
 */
export async function processWalletsConcurrently(
  wallets: Array<{ id: string; publicKey: string; userId?: string; workspaceId?: string | null }>,
  concurrency = env.WATCHER_WALLET_CONCURRENCY,
): Promise<void> {
  const queue = [...wallets];
  const workers = Array.from({ length: Math.min(concurrency, queue.length) }, async () => {
    while (queue.length > 0) {
      const wallet = queue.shift();
      if (!wallet) break;
      try {
        await processWalletPayments({ id: wallet.id, publicKey: wallet.publicKey, userId: wallet.userId });
      } catch (err: any) {
        log.error(`[WatcherWorker] Error processing wallet ${wallet.publicKey}:`, err.message || err);
      }
    }
  });
  await Promise.all(workers);
}

/** Contracts processed in parallel per poll; keeps 100 subscriptions from running strictly one by one. */
const SOROBAN_CONTRACT_CONCURRENCY = 5;

/**
 * Processes all subscribed Soroban contracts with a bounded worker pool, so a
 * slow contract no longer delays every other subscription in the iteration.
 */
export async function processSorobanContractsConcurrently(
  contractIds: string[],
  concurrency = SOROBAN_CONTRACT_CONCURRENCY,
): Promise<void> {
  const queue = [...contractIds];
  const workers = Array.from({ length: Math.min(concurrency, queue.length) }, async () => {
    while (queue.length > 0) {
      const contractId = queue.shift();
      if (!contractId) break;
      try {
        await processSorobanContractEvents(contractId);
      } catch (err: unknown) {
        const errMsg = err instanceof Error ? err.message : String(err);
        console.error(`[WatcherWorker] Error processing contract ${contractId}:`, errMsg);
      }
    }
  });
  await Promise.all(workers);
}

/**
 * Trustline / clawback sentinel pass. A failure here must never abort the
 * payment poll, so errors are logged and swallowed.
 */
async function runTrustlineSentinel(publicKeys: string[]): Promise<void> {
  try {
    await runTrustlineSentinelPass(publicKeys);
  } catch (err: unknown) {
    log.warn(`[WatcherWorker] Trustline sentinel pass failed: ${err instanceof Error ? err.message : String(err)}`);
  }
  try {
    await runManageDataSentinelPass(publicKeys);
  } catch (err: unknown) {
    log.warn(`[WatcherWorker] Manage-data sentinel pass failed: ${err instanceof Error ? err.message : String(err)}`);
  }
  try {
    await sequencePreconditionWatcher.runPass(publicKeys);
  } catch (err: unknown) {
    log.warn(`[WatcherWorker] Sequence watcher pass failed: ${err instanceof Error ? err.message : String(err)}`);
  }
  try {
    await runSponsorshipSentinelPass(publicKeys);
  } catch (err: unknown) {
    log.warn(`[WatcherWorker] Sponsorship sentinel pass failed: ${err instanceof Error ? err.message : String(err)}`);
  }
}

/**
 * Asset issuer flag / home-domain / supply sentinel. Like the trustline pass,
 * failures are logged and swallowed so the payment poll keeps running.
 */
async function runAssetIssuerSentinel(publicKeys: string[]): Promise<void> {
  try {
    await runAssetIssuerSentinelPass(publicKeys);
  } catch (err: unknown) {
    log.warn(`[WatcherWorker] Asset issuer sentinel pass failed: ${err instanceof Error ? err.message : String(err)}`);
  }
}

export async function pollOnce() {
  return tracer.startActiveSpan('watcher.pollOnce', async (pollSpan) => {
    try {
      const wallets = await prisma.wallet.findMany({ where: { deletedAt: null } });
      if (wallets.length === 0) {
        pollSpan.setStatus({ code: SpanStatusCode.OK });
        pollSpan.end();
        return;
      }
      for (const wallet of wallets) {
        try {
          await processWalletPayments({ id: wallet.id, publicKey: wallet.publicKey, userId: wallet.userId });
        } catch (err: unknown) {
          const errMsg = err instanceof Error ? err.message : String(err);
          console.error(`[WatcherWorker] Error processing wallet ${wallet.publicKey}:`, errMsg);
        }
      }
      await runTrustlineSentinel(wallets.map((wallet) => wallet.publicKey));
      await runAssetIssuerSentinel(wallets.map((wallet) => wallet.publicKey));
      const contractIds = getActiveContractIds();
      if (contractIds.length > 0) {
        await processSorobanContractsConcurrently(contractIds);
      }
      pollSpan.setStatus({ code: SpanStatusCode.OK });
    } catch (err: unknown) {
      const errMsg = err instanceof Error ? err.message : String(err);
      console.error('[WatcherWorker] Error in pollOnce:', errMsg);
      pollSpan.setStatus({ code: SpanStatusCode.OK });
    } finally {
      pollSpan.end();
    }
  });
}

export async function runWatcher() {
  log.info("[WatcherWorker] 🚀 Starting Stellar Testnet Watcher Worker...");
  const walletStreams = new Map<string, () => void>();

  // Without an SDK registered the OpenTelemetry API is a no-op, so webhook
  // dispatch spans would be silently dropped instead of reaching Jaeger.
  await startTelemetry(env.OTEL_WORKER_SERVICE_NAME);
  watcherLifecycle.registerCleanup('telemetry', async () => {
    await shutdownTelemetry();
  });

  // Opt-in scrape endpoint; unset by default so no listener is opened.
  await startWorkerMetricsServer(env.WORKER_METRICS_PORT);
  watcherLifecycle.registerCleanup('metricsServer', async () => {
    await stopWorkerMetricsServer();
  });

  // Continuous heap-growth profiling and leak snapshot capture (#1183).
  if (process.env.DIAGNOSTIC_PROFILER_ENABLED !== 'false') {
    const diagnosticProfiler = getDiagnosticProfiler('watcher');
    diagnosticProfiler.start();
    watcherLifecycle.registerCleanup('diagnosticProfiler', () => {
      diagnosticProfiler.stop();
    });
  }

  startMemoryMonitor();

  watcherLifecycle.registerCleanup('memoryMonitor', () => {
    memoryMonitor?.stop();
  });
  watcherLifecycle.registerCleanup('horizonStreams', () => {
    for (const close of walletStreams.values()) close();
    walletStreams.clear();
  });
  watcherLifecycle.registerCleanup('timeSeriesRollups', async () => {
    await timeSeriesRollupEngine.flush();
  });
  watcherLifecycle.registerCleanup('prisma', async () => {
    await prisma.$disconnect();
  });
  watcherLifecycle.registerCleanup('distributedLocks', async () => {
    await distributedLockManager.releaseAll();
  });

  await loadContractRegistry();

  // Replays alert jobs journaled to disk before a restart. A journal problem
  // must not stop ingestion, since enqueueing has its own fallback.
  await startAlertSpillover().catch((err: unknown) => {
    log.error(`[WatcherWorker] Could not open alert spillover journal: ${err instanceof Error ? err.message : String(err)}`);
  });

  // Default alert channel; real delivery channels register themselves the same way.
  contractRouter.registerChannel('log', (alert) => {
    log.info(
      `[SorobanRouter] ${alert.topic} on ${alert.contractId.substring(0, 8)}... -> ${alert.userIds.length} user(s)`,
    );
  });

  // Recover worker state from latest snapshot if available (for fast failover)
  let recoveredCursors: Map<string, string> | null = null;
  try {
    recoveredCursors = await stateSnapshotManager.recoverFromSnapshot();
    if (recoveredCursors && recoveredCursors.size > 0) {
      log.info({ cursorCount: recoveredCursors.size }, '🔄 Recovering ingestion cursors from snapshot');
      // Apply recovered cursors to database
      for (const [walletId, pagingToken] of recoveredCursors) {
        try {
          await prisma.ingestionCursor.upsert({
            where: { walletId },
            create: { walletId, pagingToken },
            update: { pagingToken },
          });
        } catch (err) {
          log.warn({ walletId, error: err }, 'Failed to restore cursor from snapshot');
        }
      }
    }
  } catch (err) {
    log.warn({ error: err }, 'Snapshot recovery failed, proceeding with fresh state');
  }

  const runPoll = async () => {
    return watcherLifecycle.runTask(async () => {
      return tracer.startActiveSpan('watcher.poll', async (pollSpan) => {
        try {
          const wallets = await prisma.wallet.findMany({ where: { deletedAt: null } });
          const activeWalletIds = new Set(wallets.map((wallet) => wallet.id));
          for (const [walletId, close] of walletStreams) {
            if (!activeWalletIds.has(walletId)) {
              close();
              walletStreams.delete(walletId);
            }
          }
          syncMonitoredAddresses(wallets);
          if (wallets.length === 0) {
            log.info(
              "[WatcherWorker] No wallets registered in DB to watch. Waiting for next poll...",
            );
            pollSpan.setStatus({ code: SpanStatusCode.OK });
            pollSpan.end();
            return;
          }

          log.info(
            `[WatcherWorker] Checking ${wallets.length} registered wallet(s)...`,
          );
          for (const wallet of wallets) {
            await processWalletPayments({ id: wallet.id, publicKey: wallet.publicKey, userId: wallet.userId });
            // set_options never appears in the payments stream, so compare signer/threshold state per poll.
            await inspectSignerChanges(wallet.publicKey);
            if (!walletStreams.has(wallet.id)) {
              walletStreams.set(
                wallet.id,
                await startHorizonSSEStream({
                  id: wallet.id,
                  publicKey: wallet.publicKey,
                  userId: wallet.userId,
                }),
              );
            }
          }

          await runTrustlineSentinel(wallets.map((wallet) => wallet.publicKey));
          await runAssetIssuerSentinel(wallets.map((wallet) => wallet.publicKey));

          const contractIds = getActiveContractIds();
          if (contractIds.length > 0) {
            log.info(
              `[WatcherWorker] Processing ${contractIds.length} Soroban contract subscriptions...`,
            );
            await processSorobanContractsConcurrently(contractIds);
          }
          pollSpan.setStatus({ code: SpanStatusCode.OK });
        } catch (err) {
          pollSpan.setStatus({ code: SpanStatusCode.ERROR, message: String(err) });
          throw err;
        } finally {
          pollSpan.end();
        }
      });
    });
  };

  const closeAllStreams = () => {
    for (const close of walletStreams.values()) close();
    walletStreams.clear();
  };

  let pollInFlight = false;
  /**
   * One ingestion pass, gated by the handover coordinator when enabled: only the
   * primary ingests. Each pass stages the network head before work and commits the
   * persisted watermark only if the whole pass succeeded, so the shared cursor
   * never gets ahead of processed ledgers.
   */
  const poll = async () => {
    const coordinator = cursorCoordinator;
    if (coordinator && !coordinator.isPrimary) {
      log.debug({ role: coordinator.role }, '[WatcherWorker] Shadow node, skipping ingestion pass');
      return null;
    }
    if (pollInFlight) return null;
    pollInFlight = true;
    try {
      let head: number | null = null;
      if (coordinator) {
        head = await getHeadLedger();
        if (head !== null) {
          try {
            await coordinator.stage(head);
          } catch (err) {
            if (err instanceof FencingError) throw err;
            if (!(err instanceof CursorRollbackError)) throw err;
            head = null; // Horizon node is behind the committed cursor; run the pass but don't move the cursor
          }
        }
      }

      const result = await runPoll();

      if (coordinator && head !== null && result !== null) {
        const target = Math.min(ledgerWatermark, head);
        if (target > 0 && target >= coordinator.committedCursor) await coordinator.commit(target);
      }
      return result;
    } catch (err) {
      if (err instanceof FencingError) {
        log.warn('[WatcherWorker] Lost primary lease mid-pass; closing streams and returning to shadow');
        closeAllStreams();
        return null;
      }
      throw err;
    } finally {
      pollInFlight = false;
    }
  };

  if (env.WATCHER_HANDOVER_ENABLED === 'true') {
    cursorCoordinator = new CursorHandoverCoordinator({
      redis: getRedisClient(),
      leaseTtlMs: env.WATCHER_HANDOVER_LEASE_TTL_MS,
      // Shadow only contends once its dependencies are actually usable.
      warmup: async () => {
        await prisma.$queryRaw`SELECT 1`;
        return true;
      },
      onPromoted: (info) => {
        ledgerWatermark = Math.max(ledgerWatermark, info.resumeFrom);
        if (info.replayWindow) {
          log.warn(
            { ...info.replayWindow },
            '⚠️ Previous primary died mid-batch; replaying window under deduplication',
          );
        }
        void poll();
      },
      onDemoted: () => closeAllStreams(),
    });
    await cursorCoordinator.start();
    // Registered after 'horizonStreams' (see above) so streams close before the lease is released.
    watcherLifecycle.registerCleanup('cursorHandover', async () => {
      await cursorCoordinator?.handOver();
    });
  }

  // Start initial poll, which opens SSE streams for active wallets and performs catch-up safety.
  await poll();

  const pollTimer = setInterval(poll, 30000);
  watcherLifecycle.trackInterval(pollTimer);

  const rollupFlushTimer = setInterval(() => {
    timeSeriesRollupEngine.flush().catch((err: unknown) => {
      log.warn({ err }, 'Failed to flush time-series rollups; buffered data will be retried');
    });
  }, 5000);
  watcherLifecycle.trackInterval(rollupFlushTimer);

  const registryTimer = setInterval(() => {
    loadContractRegistry();
  }, 300000);
  watcherLifecycle.trackInterval(registryTimer);

  // Periodic state snapshot for disaster recovery (every ~50 seconds = 10 ledgers at ~5s/ledger)
  const snapshotTimer = setInterval(async () => {
    try {
      // Use a fixed ledger offset for snapshot timing
      const currentLedger = Math.floor(Date.now() / 5000);
      await stateSnapshotManager.createSnapshot(currentLedger);
      // Cleanup old snapshots beyond retention policy
      await stateSnapshotManager.cleanupOldSnapshots();
    } catch (err) {
      log.warn({ error: err }, 'Failed to create periodic state snapshot');
    }
  }, 50000); // Approximately every 50 seconds
  watcherLifecycle.trackInterval(snapshotTimer);

  // Periodic deduplication cleanup (every 12 hours)
  const deduplicationCleanupTimer = setInterval(async () => {
    try {
      const deleted = await deduplicationPipeline.cleanupOldRecords(1); // Keep 1 day of records
      if (deleted > 0) {
        log.info({ deleted }, '🧹 Cleaned up deduplication records');
      }
    } catch (err) {
      log.warn({ error: err }, 'Failed to cleanup deduplication records');
    }
  }, 12 * 60 * 60 * 1000); // Every 12 hours
  watcherLifecycle.trackInterval(deduplicationCleanupTimer);
}

async function processSorobanContractEvents(contractId: string) {
  return tracer.startActiveSpan('watcher.processSorobanContractEvents', async (span) => {
    try {
      span.setAttribute('contract.id', contractId);
      const latestLedger = await getSorobanLatestLedger();
      if (latestLedger === 0) {
        span.setStatus({ code: SpanStatusCode.OK });
        span.end();
        return;
      }

      const lastSnapshot = await prisma.sorobanEventSnapshot.findFirst({
        where: { contractId },
        orderBy: { ledgerSeq: "desc" },
        select: { ledgerSeq: true },
      });

      const startLedger = lastSnapshot
        ? lastSnapshot.ledgerSeq + 1
        : latestLedger - 1000;
      if (startLedger > latestLedger) {
        span.setStatus({ code: SpanStatusCode.OK });
        span.end();
        return;
      }

      const { fetchContractEventsInRange } = await import("../lib/soroban");

      for await (const eventBatch of fetchContractEventsInRange(
        contractId,
        startLedger,
        latestLedger,
      )) {
        for (const event of asEnrichedSorobanEvents(eventBatch)) {
          const parsed = parseSacTransferEvent(event);
          if (!parsed) continue;

          const routes = routeEventToUsers(event);

          for (const route of routes) {
            log.info(
              `[SorobanRouter] Event ${route.topic} from ${contractId.substring(0, 8)}... routed to ${route.userIds.length} user(s)`,
            );

            await contractRouter.dispatchToChannels({
              contractId,
              topic: route.topic,
              userIds: route.userIds,
              event,
            });

            // `event.ledgerSeq` is always set by fetchContractEventsInRange
            // (it enriches every event with `ledgerSeq = evt.ledger || currentStart`),
            // so we no longer need (parsed as any).ledgerSeq.
            const ledgerSeq = event.ledgerSeq ?? 0;

            try {
              await prisma.sorobanEventSnapshot.upsert({
                where: {
                  contractId_ledgerSeq_from_to_amount: {
                    contractId: parsed.contractId,
                    ledgerSeq,
                    from: parsed.from,
                    to: parsed.to,
                    amount: parsed.amount,
                  },
                },
                create: {
                  contractId: parsed.contractId,
                  from: parsed.from,
                  to: parsed.to,
                  amount: parsed.amount,
                  ledgerSeq,
                },
                update: {},
              });

              // Also store as Payment if this transfer is relevant to a watched wallet (#528)
              const wallets = await prisma.wallet.findMany({
                where: {
                  OR: [
                    { publicKey: parsed.to },
                    { publicKey: parsed.from },
                    { userId: { in: route.userIds } },
                  ],
                },
              });
              for (const wallet of wallets) {
                const txHash = (event.txHash || `${ledgerSeq}-${event.topic?.toString() || ''}`) as string;
                const receivedAt = new Date(Date.now());
                const sacRecord: any = {
                  type: 'contract_event',
                  contractId: parsed.contractId,
                  transaction_hash: txHash,
                  created_at: receivedAt.toISOString(),
                  topic: event.topic,
                  value: event.value || event.data || {},
                };
                try {
                  await processPaymentRecord(wallet, sacRecord);
                } catch (e) {
                  // best effort
                }
              }
            } catch (err: unknown) {
              const prismaErr = err as { code?: string; message?: string };
              if (prismaErr.code !== "P2025") {
                console.warn(
                  "[SorobanRouter] Error storing event snapshot:",
                  prismaErr.message,
                );
              }
            }
          }
        }
      }
      span.setStatus({ code: SpanStatusCode.OK });
    } catch (error: unknown) {
      const errMsg = error instanceof Error ? error.message : String(error);
      span.setStatus({ code: SpanStatusCode.ERROR, message: errMsg });
      console.error(
        `[SorobanRouter] Error processing contract ${contractId}:`,
        errMsg,
      );
    } finally {
      span.end();
    }
  });
}

/**
 * Inspects a Soroban / SAC approval event for excessive or unlimited allowances (#901).
 */
export async function inspectSorobanApproval(
  rawEvent: any,
  tokenContractId: string,
) {
  const parsed = allowanceSentinelService.parseApprovalEvent(rawEvent, tokenContractId);
  if (!parsed) return null;
  return allowanceSentinelService.inspectApproval(parsed);
}

/**
 * Real-time transaction flash loan detection engine (#897).
 */
export async function inspectTransactionForFlashLoans(input: {
  txHash: string;
  ledgerSeq: number;
  invocations?: any[];
  operations?: any[];
  events?: any[];
}) {
  return flashLoanDetector.analyzeTransaction(input);
}

/**
 * Soroban PRNG grinding detector (#1029): feed it every invocation that
 * reaches a randomized target through a wrapper contract, in ledger order.
 */
export async function inspectInvocationForPrngGrinding(input: PrngInvocationRecord) {
  return prngGrindingDetector.recordInvocation(input);
}

/**
 * Contract governance & authority sentinel monitor (#899).
 */
export async function inspectContractGovernance(event: any) {
  return contractGovernanceSentinel.parseGovernanceEvent(event);
}

/**
 * Intra-ledger MEV detector: scans every swap of one closed ledger for cyclic
 * arbitrage and sandwich extraction and alerts affected pool subscribers (#970).
 */
export async function inspectLedgerForMev(swaps: readonly LedgerSwap[]) {
  return mevArbitrageDetector.analyzeAndNotify(swaps);
}

/**
 * Fee-bump sponsor sentinel: unwraps CAP-0015 envelopes, tracks rolling hourly
 * fee burn per sponsor and alerts on fee surges or failed inner transactions (#978).
 */
export function inspectFeeBumpTransaction(record: HorizonFeeBumpRecord, networkPassphrase: string) {
  return feeBumpSentinel.inspectHorizonTransaction(record, networkPassphrase);
}

/**
 * Classic protocol-18 liquidity pool watcher: decodes deposit/withdraw operations,
 * values LP shares, derives price bounds and slippage, and alerts subscribers
 * watching the acting wallet or the pool ID (#982). Non-pool operations are ignored.
 */
export async function inspectClassicAmmOperations(ops: readonly HorizonLiquidityPoolOperation[]) {
  try {
    return await classicAmmWatcher.inspectOperations(ops);
  } catch (err) {
    log.warn({ err: err instanceof Error ? err.message : String(err) }, 'Classic AMM inspection failed');
    return [];
  }
}

/**
 * Soroban resource saturation profiler: decodes a transaction's TransactionMetaV3
 * and warns the contract owner when CPU, memory or ledger read/write usage crosses
 * 80% of the network maximum, before invocations start hitting ResourceLimitExceeded (#972).
 */
export async function inspectSorobanResourceUsage(input: ProfileInput) {
  try {
    return await resourceSaturationProfiler.profile(input);
  } catch (err) {
    log.warn({ txHash: input.txHash, err: err instanceof Error ? err.message : String(err) }, 'Resource profiling failed');
    return null;
  }
}

/**
 * Soroban cross-contract call graph tracer: decodes a transaction's
 * `TransactionMetaV3` diagnostic events and reconstructs the actual nested
 * invocation tree the host executed (not just what was authorized), with
 * per-hop contract, function, arguments and return value (#725). Returns
 * null when the transaction carries no Soroban meta or diagnostic events
 * (e.g. a classic payment, or an invocation submitted without the
 * diagnostic-events XDR flag).
 */
export function inspectSorobanCallGraph(resultMetaXdr: string): CallGraphTraceResult | null {
  try {
    const meta = stellarXdr.TransactionMeta.fromXDR(resultMetaXdr, 'base64');
    if (meta.switch() !== 3) return null;
    const sorobanMeta = meta.v3().sorobanMeta();
    if (!sorobanMeta) return null;
    return traceCallGraph(sorobanMeta.diagnosticEvents());
  } catch (err) {
    log.warn({ err: err instanceof Error ? err.message : String(err) }, 'Call graph tracing failed');
    return null;
  }
}

/**
 * Soroban footprint contention analyzer: for one closed ledger, finds storage keys
 * written by several transactions (which forces Soroban to serialize them) and alerts
 * contract watchers when more than 30% of a contract's invocations collide on one key (#1164).
 */
export function inspectLedgerFootprintContention(ledger: FootprintLedgerInput) {
  try {
    return footprintContentionAnalyzer.analyzeLedger(ledger);
  } catch (err) {
    log.warn({ ledgerSeq: ledger.ledgerSeq, err: err instanceof Error ? err.message : String(err) }, 'Footprint contention analysis failed');
    return null;
  }
}

/**
 * Signer / threshold mutation sentinel: diffs the account's current signer set
 * and thresholds against the last stored baseline and alerts on additions,
 * removals, weight changes, threshold edits and master-key zeroing.
 * Failures are isolated so a bad account never stalls payment ingestion.
 */
export async function inspectSignerChanges(accountId: string) {
  try {
    return await signerWatcher.checkAccount(accountId);
  } catch (err) {
    log.warn({ accountId, err: err instanceof Error ? err.message : String(err) }, 'Signer inspection failed');
    return null;
  }
}

/**
 * Ledger-level entry point: scans raw `LedgerCloseMeta` XDR (bytes or base64) with the
 * WASM reader, keeps only `set_options` operations, and for each one whose source account
 * is a monitored address (radix lookup) runs the signer/threshold sentinel immediately
 * instead of waiting for the next poll.
 */
export async function processLedgerCloseMeta(
  meta: Uint8Array | string,
  inspect: (accountId: string) => Promise<unknown> = inspectSignerChanges,
) {
  const scan = scanLedgerOperations(meta, operationMask('setOptions'));
  const accounts = new Set<string>();
  for (const op of scan.operations) {
    if (monitoredAddresses.has(op.sourceAccount)) accounts.add(op.sourceAccount);
  }
  await Promise.all([...accounts].map((accountId) => inspect(accountId)));
  return {
    ledgerSeq: scan.header.ledgerSeq,
    engine: scan.engine,
    setOptionsOperations: scan.operations.length,
    inspectedAccounts: [...accounts],
  };
}

export interface WatcherShutdownResources {
  watcherLifecycle?: WorkerLifecycleManager;
  prisma?: { $disconnect: () => Promise<unknown> };
  watcherIntervalId?: NodeJS.Timeout;
  exitFn?: (code: number) => void;
  timeoutMs?: number;
}

export function createWatcherShutdownHandler(resources: WatcherShutdownResources = {}) {
  let isShuttingDown = false;
  return async (signal = 'SIGTERM') => {
    if (isShuttingDown) return;
    isShuttingDown = true;
    const exit = resources.exitFn ?? process.exit;
    const timeoutMs = resources.timeoutMs ?? 5000;
    console.log(`[WatcherWorker] Received ${signal}. Shutting down gracefully...`);

    const forceTimer = setTimeout(() => {
      console.error('[WatcherWorker] Forcefully shutting down after timeout');
      exit(1);
    }, timeoutMs);
    if (typeof forceTimer.unref === 'function') {
      forceTimer.unref();
    }

    if (resources.watcherIntervalId !== undefined) {
      clearInterval(resources.watcherIntervalId);
    }

    try {
      if (resources.watcherLifecycle) {
        await resources.watcherLifecycle.drainAndShutdown(signal);
      }
      const prismaClient = resources.prisma ?? prisma;
      await prismaClient.$disconnect();
      clearTimeout(forceTimer);
      console.log('[WatcherWorker] Shutdown complete.');
      exit(0);
    } catch (err) {
      clearTimeout(forceTimer);
      console.error('[WatcherWorker] Error during shutdown:', err);
      exit(1);
    }
  };
}

if (require.main === module) {
  registerSupervisorHeartbeat();
  startMemoryMonitor();
  runWatcher();
  // Loaded lazily so importing the watcher (e.g. in tests) never opens relay connections.
  void import('./outbox.worker').then(({ runOutboxRelay }) => runOutboxRelay());

  // Issue #20 / #536: Graceful shutdown for the watcher worker process
  let watcherIntervalId: NodeJS.Timeout | undefined;

  // Patch runWatcher to capture the interval handle so we can stop it
  const originalSetInterval = global.setInterval;
  (global as any).setInterval = (fn: (...args: any[]) => void, delay?: number, ...args: any[]) => {
    const id = originalSetInterval(fn, delay, ...args);
    watcherIntervalId = id;
    return id;
  };

  const shutdown = createWatcherShutdownHandler({
    watcherLifecycle,
    prisma,
    watcherIntervalId,
    timeoutMs: 5000,
  });

  process.once('SIGTERM', () => void shutdown('SIGTERM'));
  process.once('SIGINT', () => void shutdown('SIGINT'));
}
