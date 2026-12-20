'use client';

import React from 'react';

export type QuotaState = 'healthy' | 'warning' | 'critical' | 'exceeded';

export interface QuotaStatus {
  ratio: number;
  percent: number;
  state: QuotaState;
  label: string;
}

export const QUOTA_WARNING_THRESHOLD = 0.75;
export const QUOTA_CRITICAL_THRESHOLD = 0.95;

/** Maps utilization onto the gauge colour states: 75% warning, 95% critical, >100% exceeded. */
export function getQuotaStatus(used: number, limit: number): QuotaStatus {
  const safeUsed = Number.isFinite(used) ? Math.max(0, used) : 0;
  const safeLimit = Number.isFinite(limit) ? limit : 0;
  const ratio = safeLimit > 0 ? safeUsed / safeLimit : safeUsed > 0 ? Infinity : 0;
  const percent = Number.isFinite(ratio) ? Math.round(ratio * 100) : 100;

  let state: QuotaState = 'healthy';
  let label = 'Healthy';
  if (ratio > 1) {
    state = 'exceeded';
    label = 'Exceeded';
  } else if (ratio >= QUOTA_CRITICAL_THRESHOLD) {
    state = 'critical';
    label = 'Critical';
  } else if (ratio >= QUOTA_WARNING_THRESHOLD) {
    state = 'warning';
    label = 'Warning';
  }

  return { ratio, percent, state, label };
}

const STATE_STYLES: Record<QuotaState, { ring: string; text: string; bar: string; badge: string; border: string }> = {
  healthy: {
    ring: '#34d399',
    text: 'text-emerald-300',
    bar: 'bg-emerald-400',
    badge: 'bg-emerald-500/15 text-emerald-300 border-emerald-500/30',
    border: 'border-emerald-500/20',
  },
  warning: {
    ring: '#fbbf24',
    text: 'text-amber-300',
    bar: 'bg-amber-400',
    badge: 'bg-amber-500/15 text-amber-300 border-amber-500/30',
    border: 'border-amber-500/30',
  },
  critical: {
    ring: '#fb923c',
    text: 'text-orange-300',
    bar: 'bg-orange-400',
    badge: 'bg-orange-500/15 text-orange-300 border-orange-500/30',
    border: 'border-orange-500/30',
  },
  exceeded: {
    ring: '#f87171',
    text: 'text-red-300',
    bar: 'bg-red-500',
    badge: 'bg-red-500/15 text-red-300 border-red-500/30',
    border: 'border-red-500/40',
  },
};

export interface QuotaGaugeCardProps {
  id: string;
  label: string;
  used: number;
  limit: number;
  unit?: string;
  helperText?: string;
}

const formatter = new Intl.NumberFormat('en-US');

export function formatQuotaNumber(value: number): string {
  if (!Number.isFinite(value)) return '0';
  return formatter.format(Math.round(value));
}

export function QuotaGaugeCard({
  id,
  label,
  used,
  limit,
  unit,
  helperText,
}: QuotaGaugeCardProps) {
  const status = getQuotaStatus(used, limit);
  const styles = STATE_STYLES[status.state];
  const radius = 42;
  const circumference = 2 * Math.PI * radius;
  const fillRatio = Number.isFinite(status.ratio) ? Math.min(1, Math.max(0, status.ratio)) : 1;
  const dashOffset = circumference * (1 - fillRatio);
  const unitLabel = unit ? ` ${unit}` : '';

  return (
    <div
      data-testid={`quota-gauge-${id}`}
      data-state={status.state}
      className={`rounded-2xl border ${styles.border} bg-slate-900/60 p-5 backdrop-blur-xl shadow-xl`}
    >
      <div className="flex items-start justify-between gap-3">
        <div>
          <p className="text-xs font-semibold uppercase tracking-wide text-slate-400">{label}</p>
          <p className={`mt-1 text-2xl font-bold ${styles.text}`} data-testid={`quota-percent-${id}`}>
            {status.percent}%
          </p>
        </div>
        <span
          className={`px-2 py-0.5 rounded-full border text-[10px] font-semibold uppercase tracking-wide ${styles.badge}`}
          data-testid={`quota-state-${id}`}
        >
          {status.label}
        </span>
      </div>

      <div className="mt-4 flex items-center gap-4">
        <svg viewBox="0 0 100 100" className="h-20 w-20 -rotate-90" aria-hidden="true">
          <circle cx="50" cy="50" r={radius} fill="none" stroke="rgba(148,163,184,0.18)" strokeWidth="10" />
          <circle
            cx="50"
            cy="50"
            r={radius}
            fill="none"
            stroke={styles.ring}
            strokeWidth="10"
            strokeLinecap="round"
            strokeDasharray={circumference}
            strokeDashoffset={dashOffset}
          />
        </svg>
        <div className="text-sm text-slate-300">
          <div className="font-mono text-slate-100">
            {formatQuotaNumber(used)} / {formatQuotaNumber(limit)}
            {unitLabel}
          </div>
          {helperText ? <p className="mt-1 text-xs text-slate-500">{helperText}</p> : null}
        </div>
      </div>

      <div
        className="mt-4 h-2 w-full overflow-hidden rounded-full bg-slate-800"
        role="progressbar"
        aria-label={`${label} utilization`}
        aria-valuemin={0}
        aria-valuemax={100}
        aria-valuenow={Math.min(100, Math.max(0, status.percent))}
      >
        <div className={`h-full rounded-full transition-all ${styles.bar}`} style={{ width: `${fillRatio * 100}%` }} />
      </div>
    </div>
  );
}
