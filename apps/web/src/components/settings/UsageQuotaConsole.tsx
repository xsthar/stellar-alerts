'use client';

import React, { useEffect, useMemo, useState } from 'react';
import { QuotaGaugeCard, formatQuotaNumber } from './QuotaGaugeCard';

export type NotificationChannel = 'webhook' | 'telegram' | 'email' | 'slack';

export const DELIVERY_CHANNELS: Array<{
  key: NotificationChannel;
  label: string;
  color: string;
}> = [
  { key: 'webhook', label: 'Webhook', color: '#22d3ee' },
  { key: 'telegram', label: 'Telegram', color: '#60a5fa' },
  { key: 'email', label: 'Email', color: '#a78bfa' },
  { key: 'slack', label: 'Slack', color: '#f472b6' },
];

export interface UsageQuotaMetric {
  used: number;
  limit: number;
  unit?: string;
}

export interface DailyDeliveryPoint {
  /** UTC day, `YYYY-MM-DD`. */
  date: string;
  webhook?: number;
  telegram?: number;
  email?: number;
  slack?: number;
}

export interface NoisyRule {
  id: string;
  name: string;
  walletLabel?: string | null;
  deliveryCount: number;
  primaryChannel?: NotificationChannel | string | null;
  stormBundlingEnabled?: boolean;
}

export interface UsageQuotaData {
  workspaceName?: string;
  planName?: string;
  periodStart?: string;
  periodEnd?: string;
  quotas: {
    watchedWallets: UsageQuotaMetric;
    monthlyWebhookDispatches: UsageQuotaMetric;
    apiCalls: UsageQuotaMetric;
    teamSeats: UsageQuotaMetric;
  };
  dailyDeliveries: DailyDeliveryPoint[];
  topRules: NoisyRule[];
}

export interface ChannelSeriesPoint {
  date: string;
  webhook: number;
  telegram: number;
  email: number;
  slack: number;
  total: number;
}

export interface BurnProjection {
  mtdTotal: number;
  daysElapsed: number;
  daysInMonth: number;
  dailyAverage: number;
  projectedTotal: number;
}

function toDateKey(date: Date): string {
  return date.toISOString().slice(0, 10);
}

function startOfUtcDay(date: Date): Date {
  return new Date(Date.UTC(date.getUTCFullYear(), date.getUTCMonth(), date.getUTCDate()));
}

function channelValue(point: DailyDeliveryPoint, channel: NotificationChannel): number {
  const value = Number(point[channel] ?? 0);
  return Number.isFinite(value) && value > 0 ? value : 0;
}

/** Builds a zero-filled 30-day series ending on `referenceDate`, segmented by channel. */
export function buildThirtyDayChannelSeries(
  dailyDeliveries: DailyDeliveryPoint[] = [],
  referenceDate: Date = new Date(),
): ChannelSeriesPoint[] {
  const end = startOfUtcDay(referenceDate);
  const buckets = new Map<string, ChannelSeriesPoint>();
  for (let offset = 29; offset >= 0; offset -= 1) {
    const day = new Date(end);
    day.setUTCDate(end.getUTCDate() - offset);
    const date = toDateKey(day);
    buckets.set(date, { date, webhook: 0, telegram: 0, email: 0, slack: 0, total: 0 });
  }

  for (const point of dailyDeliveries) {
    const bucket = buckets.get(String(point.date).slice(0, 10));
    if (!bucket) continue;
    bucket.webhook += channelValue(point, 'webhook');
    bucket.telegram += channelValue(point, 'telegram');
    bucket.email += channelValue(point, 'email');
    bucket.slack += channelValue(point, 'slack');
    bucket.total = bucket.webhook + bucket.telegram + bucket.email + bucket.slack;
  }

  return Array.from(buckets.values());
}

/**
 * Projects end-of-month delivery volume from month-to-date daily totals
 * (linear burn-rate extrapolation).
 */
export function projectMonthEndBurn(
  dailyDeliveries: DailyDeliveryPoint[] = [],
  referenceDate: Date = new Date(),
): BurnProjection {
  const ref = startOfUtcDay(referenceDate);
  const year = ref.getUTCFullYear();
  const month = ref.getUTCMonth();
  const monthPrefix = `${year}-${String(month + 1).padStart(2, '0')}`;
  const daysInMonth = new Date(Date.UTC(year, month + 1, 0)).getUTCDate();
  const daysElapsed = Math.max(1, ref.getUTCDate());

  let mtdTotal = 0;
  for (const point of dailyDeliveries) {
    const date = String(point.date).slice(0, 10);
    if (!date.startsWith(monthPrefix)) continue;
    const day = Number.parseInt(date.slice(8, 10), 10);
    if (!Number.isFinite(day) || day > daysElapsed) continue;
    mtdTotal +=
      channelValue(point, 'webhook') +
      channelValue(point, 'telegram') +
      channelValue(point, 'email') +
      channelValue(point, 'slack');
  }

  const dailyAverage = mtdTotal / daysElapsed;
  const projectedTotal = Math.round(dailyAverage * daysInMonth);
  return { mtdTotal, daysElapsed, daysInMonth, dailyAverage, projectedTotal };
}

/** Returns the top-N noisiest rules ordered by delivery volume (deterministic tie-break). */
export function rankTopRules(rules: NoisyRule[] = [], limit: number = 10): NoisyRule[] {
  return [...rules]
    .sort((a, b) => {
      if (b.deliveryCount !== a.deliveryCount) return b.deliveryCount - a.deliveryCount;
      return a.name.localeCompare(b.name);
    })
    .slice(0, limit);
}

export function tuneRuleHref(ruleId: string, stormBundling = false): string {
  const params = new URLSearchParams({ tune: ruleId });
  if (stormBundling) params.set('stormBundling', '1');
  return `/dashboard/rules/new?${params.toString()}`;
}

function formatDateLabel(date: string): string {
  const parsed = new Date(`${date}T00:00:00Z`);
  if (Number.isNaN(parsed.getTime())) return date;
  return parsed.toLocaleDateString('en-US', { month: 'short', day: 'numeric', timeZone: 'UTC' });
}

const CHART_WIDTH = 720;
const CHART_HEIGHT = 240;
const CHART_PADDING = 28;

export interface UsageQuotaConsoleProps {
  data?: UsageQuotaData;
  workspaceId?: string;
  accessToken?: string;
  apiBaseUrl?: string;
  referenceDate?: Date;
  onTuneRule?: (rule: NoisyRule) => void;
}

export function UsageQuotaConsole({
  data: providedData,
  workspaceId,
  accessToken,
  apiBaseUrl,
  referenceDate = new Date(),
  onTuneRule,
}: UsageQuotaConsoleProps) {
  const [fetchedData, setFetchedData] = useState<UsageQuotaData | null>(null);
  const [status, setStatus] = useState<'idle' | 'loading' | 'error'>(
    providedData ? 'idle' : 'loading',
  );
  const [error, setError] = useState<string | null>(null);

  const data = providedData ?? fetchedData;
  const baseUrl =
    apiBaseUrl ?? process.env.NEXT_PUBLIC_API_BASE_URL ?? process.env.NEXT_PUBLIC_API_URL ?? 'http://localhost:3001';

  useEffect(() => {
    if (providedData || !workspaceId) return;
    let cancelled = false;
    async function load() {
      setStatus('loading');
      setError(null);
      try {
        const response = await fetch(`${baseUrl}/workspaces/${encodeURIComponent(workspaceId!)}/usage`, {
          headers: accessToken ? { Authorization: `Bearer ${accessToken}` } : {},
        });
        if (!response.ok) throw new Error(`Usage request failed with HTTP ${response.status}`);
        const payload = (await response.json()) as UsageQuotaData;
        if (!cancelled) {
          setFetchedData(payload);
          setStatus('idle');
        }
      } catch (err) {
        if (!cancelled) {
          setStatus('error');
          setError(err instanceof Error ? err.message : 'Could not load usage data');
        }
      }
    }
    void load();
    return () => {
      cancelled = true;
    };
  }, [accessToken, baseUrl, providedData, workspaceId]);

  const series = useMemo(
    () => buildThirtyDayChannelSeries(data?.dailyDeliveries ?? [], referenceDate),
    [data?.dailyDeliveries, referenceDate],
  );
  const projection = useMemo(
    () => projectMonthEndBurn(data?.dailyDeliveries ?? [], referenceDate),
    [data?.dailyDeliveries, referenceDate],
  );
  const topRules = useMemo(() => rankTopRules(data?.topRules ?? [], 10), [data?.topRules]);

  if (!data) {
    return (
      <section data-testid="usage-quota-console" className="rounded-2xl border border-slate-800 bg-slate-900/60 p-6">
        <h1 className="text-xl font-bold text-white">Workspace usage</h1>
        {status === 'error' ? (
          <p role="alert" className="mt-2 text-sm text-red-300">
            {error ?? 'Could not load usage data'}
          </p>
        ) : (
          <p role="status" className="mt-2 text-sm text-slate-400">
            Loading usage…
          </p>
        )}
      </section>
    );
  }

  const maxDailyTotal = Math.max(1, ...series.map((point) => point.total));
  const drawableWidth = CHART_WIDTH - CHART_PADDING * 2;
  const drawableHeight = CHART_HEIGHT - CHART_PADDING * 2;
  const barStep = drawableWidth / Math.max(series.length, 1);
  const barWidth = Math.max(2, barStep * 0.65);

  return (
    <section data-testid="usage-quota-console" className="space-y-6">
      <header className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-2xl font-bold text-white">Workspace usage &amp; billing</h1>
          <p className="text-sm text-slate-400">
            {data.workspaceName ?? 'Workspace'}
            {data.planName ? ` · ${data.planName} plan` : ''}
            {data.periodStart && data.periodEnd ? ` · ${data.periodStart} → ${data.periodEnd}` : ''}
          </p>
        </div>
        <span className="rounded-full border border-cyan-500/30 bg-cyan-500/10 px-3 py-1 text-xs font-semibold text-cyan-200">
          Quota utilization
        </span>
      </header>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
        <QuotaGaugeCard
          id="watched-wallets"
          label="Watched wallets"
          used={data.quotas.watchedWallets.used}
          limit={data.quotas.watchedWallets.limit}
          unit={data.quotas.watchedWallets.unit ?? 'wallets'}
        />
        <QuotaGaugeCard
          id="monthly-webhook-dispatches"
          label="Monthly webhook dispatches"
          used={data.quotas.monthlyWebhookDispatches.used}
          limit={data.quotas.monthlyWebhookDispatches.limit}
          unit={data.quotas.monthlyWebhookDispatches.unit ?? 'deliveries'}
        />
        <QuotaGaugeCard
          id="api-calls"
          label="API calls"
          used={data.quotas.apiCalls.used}
          limit={data.quotas.apiCalls.limit}
          unit={data.quotas.apiCalls.unit ?? 'calls'}
        />
        <QuotaGaugeCard
          id="team-seats"
          label="Team seats"
          used={data.quotas.teamSeats.used}
          limit={data.quotas.teamSeats.limit}
          unit={data.quotas.teamSeats.unit ?? 'seats'}
        />
      </div>

      <div className="grid grid-cols-1 gap-4 xl:grid-cols-[1fr_260px]">
        <div className="rounded-2xl border border-slate-800 bg-slate-900/60 p-5">
          <div className="flex flex-wrap items-start justify-between gap-3">
            <div>
              <h2 className="text-base font-semibold text-white">30-day delivery volume</h2>
              <p className="text-xs text-slate-400">Daily dispatches segmented by notification channel.</p>
            </div>
            <div className="flex flex-wrap gap-3" aria-label="Delivery channel legend">
              {DELIVERY_CHANNELS.map((channel) => (
                <span key={channel.key} className="flex items-center gap-1.5 text-xs text-slate-300">
                  <span className="h-2.5 w-2.5 rounded-sm" style={{ backgroundColor: channel.color }} />
                  {channel.label}
                </span>
              ))}
            </div>
          </div>

          <svg
            data-testid="delivery-volume-chart"
            viewBox={`0 0 ${CHART_WIDTH} ${CHART_HEIGHT}`}
            role="img"
            aria-label="Thirty day delivery volume by channel"
            className="mt-4 h-auto w-full"
          >
            <line
              x1={CHART_PADDING}
              y1={CHART_HEIGHT - CHART_PADDING}
              x2={CHART_WIDTH - CHART_PADDING}
              y2={CHART_HEIGHT - CHART_PADDING}
              stroke="#334155"
              strokeWidth="1"
            />
            {series.map((point, index) => {
              const x = CHART_PADDING + index * barStep + (barStep - barWidth) / 2;
              let stackY = CHART_HEIGHT - CHART_PADDING;
              return (
                <g key={point.date}>
                  {DELIVERY_CHANNELS.map((channel) => {
                    const value = point[channel.key];
                    const height = (value / maxDailyTotal) * drawableHeight;
                    stackY -= height;
                    if (value <= 0) return null;
                    return (
                      <rect
                        key={channel.key}
                        data-testid={`delivery-bar-${point.date}-${channel.key}`}
                        x={x}
                        y={stackY}
                        width={barWidth}
                        height={height}
                        fill={channel.color}
                        rx={1}
                      >
                        <title>
                          {formatDateLabel(point.date)} · {channel.label}: {value}
                        </title>
                      </rect>
                    );
                  })}
                  {(index === 0 || index === series.length - 1 || index % 7 === 0) && (
                    <text
                      x={x + barWidth / 2}
                      y={CHART_HEIGHT - CHART_PADDING + 16}
                      textAnchor="middle"
                      fontSize="10"
                      fill="#64748b"
                    >
                      {formatDateLabel(point.date)}
                    </text>
                  )}
                </g>
              );
            })}
          </svg>
        </div>

        <div
          data-testid="burn-projection"
          className="flex flex-col justify-between gap-4 rounded-2xl border border-slate-800 bg-slate-900/60 p-5"
        >
          <div>
            <h2 className="text-base font-semibold text-white">Projected month-end burn</h2>
            <p className="mt-1 text-xs text-slate-400">
              Linear projection from {projection.daysElapsed} of {projection.daysInMonth} days.
            </p>
          </div>
          <div>
            <p className="text-3xl font-bold text-cyan-300" data-testid="burn-projection-total">
              {formatQuotaNumber(projection.projectedTotal)}
            </p>
            <p className="text-xs text-slate-400">projected deliveries this month</p>
          </div>
          <dl className="space-y-1 text-xs text-slate-400">
            <div className="flex justify-between">
              <dt>Month to date</dt>
              <dd className="font-mono text-slate-200">{formatQuotaNumber(projection.mtdTotal)}</dd>
            </div>
            <div className="flex justify-between">
              <dt>Daily average</dt>
              <dd className="font-mono text-slate-200">{projection.dailyAverage.toFixed(1)}</dd>
            </div>
          </dl>
        </div>
      </div>

      <div className="rounded-2xl border border-slate-800 bg-slate-900/60 p-5">
        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h2 className="text-base font-semibold text-white">Top noisy alert rules</h2>
            <p className="text-xs text-slate-400">
              Ranked by delivery count. Tune a rule or add storm bundling to cut alert volume.
            </p>
          </div>
        </div>

        {topRules.length === 0 ? (
          <p className="mt-4 text-sm text-slate-500">No rule deliveries recorded in this period.</p>
        ) : (
          <div className="mt-4 overflow-x-auto">
            <table className="min-w-full text-left text-sm">
              <thead>
                <tr className="border-b border-slate-800 text-xs uppercase tracking-wide text-slate-500">
                  <th className="py-2 pr-3">#</th>
                  <th className="py-2 pr-3">Rule</th>
                  <th className="py-2 pr-3">Primary channel</th>
                  <th className="py-2 pr-3 text-right">Deliveries</th>
                  <th className="py-2 text-right">Actions</th>
                </tr>
              </thead>
              <tbody>
                {topRules.map((rule, index) => (
                  <tr
                    key={rule.id}
                    data-testid={`noisy-rule-${rule.id}`}
                    className="border-b border-slate-800/60 last:border-none"
                  >
                    <td className="py-3 pr-3 font-mono text-slate-500">{index + 1}</td>
                    <td className="py-3 pr-3">
                      <div className="font-medium text-slate-100">{rule.name}</div>
                      {rule.walletLabel ? (
                        <div className="text-xs text-slate-500">{rule.walletLabel}</div>
                      ) : null}
                    </td>
                    <td className="py-3 pr-3 text-xs text-slate-300">
                      {rule.primaryChannel
                        ? DELIVERY_CHANNELS.find((channel) => channel.key === rule.primaryChannel)?.label ??
                          rule.primaryChannel
                        : '—'}
                      {rule.stormBundlingEnabled ? (
                        <span className="ml-2 rounded-full border border-emerald-500/30 bg-emerald-500/10 px-2 py-0.5 text-[10px] font-semibold text-emerald-300">
                          Storm bundling on
                        </span>
                      ) : null}
                    </td>
                    <td className="py-3 pr-3 text-right font-mono text-slate-100">
                      {formatQuotaNumber(rule.deliveryCount)}
                    </td>
                    <td className="py-3 text-right">
                      <div className="flex justify-end gap-2">
                        <a
                          href={tuneRuleHref(rule.id)}
                          data-testid={`tune-rule-${rule.id}`}
                          onClick={() => onTuneRule?.(rule)}
                          className="rounded-lg border border-slate-700 bg-slate-950/60 px-2.5 py-1 text-xs font-semibold text-slate-200 hover:border-cyan-500/50 hover:text-cyan-200"
                        >
                          Tune
                        </a>
                        <a
                          href={tuneRuleHref(rule.id, true)}
                          data-testid={`bundle-rule-${rule.id}`}
                          onClick={() => onTuneRule?.(rule)}
                          className="rounded-lg border border-cyan-500/40 bg-cyan-500/10 px-2.5 py-1 text-xs font-semibold text-cyan-200 hover:border-cyan-400"
                        >
                          {rule.stormBundlingEnabled ? 'Storm bundling' : 'Add storm bundling'}
                        </a>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </section>
  );
}
