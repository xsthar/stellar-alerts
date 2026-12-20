import React from 'react';
import { describe, it, expect, vi } from 'vitest';
import { render, screen, fireEvent } from '@testing-library/react';
import {
  UsageQuotaConsole,
  buildThirtyDayChannelSeries,
  projectMonthEndBurn,
  rankTopRules,
  type UsageQuotaData,
} from '../UsageQuotaConsole';
import { getQuotaStatus } from '../QuotaGaugeCard';

const REFERENCE_DATE = new Date('2026-12-10T00:00:00.000Z');

function makeDailyDeliveries() {
  // 10 days in December, 100 deliveries/day: 60 webhook + 20 telegram + 15 email + 5 slack.
  return Array.from({ length: 10 }, (_, index) => ({
    date: `2026-12-${String(index + 1).padStart(2, '0')}`,
    webhook: 60,
    telegram: 20,
    email: 15,
    slack: 5,
  }));
}

function makeData(overrides: Partial<UsageQuotaData['quotas']> = {}): UsageQuotaData {
  return {
    workspaceName: 'Acme Treasury',
    planName: 'Scale',
    periodStart: '2026-12-01',
    periodEnd: '2026-12-31',
    quotas: {
      watchedWallets: { used: 4, limit: 10 },
      monthlyWebhookDispatches: { used: 80, limit: 100 },
      apiCalls: { used: 960, limit: 1000 },
      teamSeats: { used: 6, limit: 5 },
      ...overrides,
    },
    dailyDeliveries: makeDailyDeliveries(),
    topRules: [
      { id: 'r-low', name: 'Low volume', deliveryCount: 12, primaryChannel: 'email' },
      { id: 'r-noisy', name: 'Exchange inflows', deliveryCount: 900, primaryChannel: 'webhook', walletLabel: 'Treasury hot wallet' },
      { id: 'r-mid', name: 'Large XLM transfers', deliveryCount: 200, primaryChannel: 'telegram', stormBundlingEnabled: true },
    ],
  };
}

describe('getQuotaStatus', () => {
  it('returns healthy, warning (>=75%), critical (>=95%) and exceeded (>100%) states', () => {
    expect(getQuotaStatus(40, 100).state).toBe('healthy');
    expect(getQuotaStatus(75, 100).state).toBe('warning');
    expect(getQuotaStatus(80, 100).state).toBe('warning');
    expect(getQuotaStatus(95, 100).state).toBe('critical');
    expect(getQuotaStatus(100, 100).state).toBe('critical');
    expect(getQuotaStatus(101, 100).state).toBe('exceeded');
    expect(getQuotaStatus(101, 100).percent).toBe(101);
  });
});

describe('projectMonthEndBurn', () => {
  it('projects end-of-month burn linearly from month-to-date daily volume', () => {
    const projection = projectMonthEndBurn(makeDailyDeliveries(), REFERENCE_DATE);
    expect(projection.mtdTotal).toBe(1000);
    expect(projection.daysElapsed).toBe(10);
    expect(projection.daysInMonth).toBe(31);
    expect(projection.dailyAverage).toBe(100);
    expect(projection.projectedTotal).toBe(3100);
  });

  it('does not count deliveries outside the reference month', () => {
    const projection = projectMonthEndBurn(
      [
        { date: '2026-11-30', webhook: 500 },
        { date: '2026-12-01', webhook: 10 },
        { date: '2026-12-10', webhook: 10 },
      ],
      REFERENCE_DATE,
    );
    expect(projection.mtdTotal).toBe(20);
    expect(projection.projectedTotal).toBe(Math.round((20 / 10) * 31));
  });
});

describe('UsageQuotaConsole', () => {
  it('renders healthy, warning, critical and exceeded quota states', () => {
    render(<UsageQuotaConsole data={makeData()} referenceDate={REFERENCE_DATE} />);

    expect(screen.getByTestId('quota-gauge-watched-wallets')).toHaveAttribute('data-state', 'healthy');
    expect(screen.getByTestId('quota-gauge-monthly-webhook-dispatches')).toHaveAttribute('data-state', 'warning');
    expect(screen.getByTestId('quota-gauge-api-calls')).toHaveAttribute('data-state', 'critical');
    expect(screen.getByTestId('quota-gauge-team-seats')).toHaveAttribute('data-state', 'exceeded');

    expect(screen.getByTestId('quota-percent-monthly-webhook-dispatches')).toHaveTextContent('80%');
    expect(screen.getByTestId('quota-state-team-seats')).toHaveTextContent('Exceeded');
    expect(screen.getByTestId('quota-percent-team-seats')).toHaveTextContent('120%');
  });

  it('renders the 30-day channel-segmented chart and the projected month-end burn estimate', () => {
    render(<UsageQuotaConsole data={makeData()} referenceDate={REFERENCE_DATE} />);

    expect(screen.getByTestId('delivery-volume-chart')).toBeInTheDocument();
    expect(screen.getByTestId('delivery-bar-2026-12-01-webhook')).toBeInTheDocument();
    expect(screen.getByTestId('delivery-bar-2026-12-10-slack')).toBeInTheDocument();
    expect(screen.getByTestId('burn-projection')).toBeInTheDocument();
    expect(screen.getByTestId('burn-projection-total')).toHaveTextContent('3,100');

    const series = buildThirtyDayChannelSeries(makeDailyDeliveries(), REFERENCE_DATE);
    expect(series).toHaveLength(30);
    expect(series[series.length - 1]).toMatchObject({
      date: '2026-12-10',
      webhook: 60,
      telegram: 20,
      email: 15,
      slack: 5,
      total: 100,
    });
  });

  it('ranks the top 10 noisy rules and links each to tune or storm-bundling actions', () => {
    const manyRules = Array.from({ length: 12 }, (_, index) => ({
      id: `rule-${index}`,
      name: `Rule ${index}`,
      deliveryCount: index * 10,
    }));
    const data = makeData();
    data.topRules = manyRules;

    expect(rankTopRules(manyRules)).toHaveLength(10);

    const onTuneRule = vi.fn();
    render(<UsageQuotaConsole data={data} referenceDate={REFERENCE_DATE} onTuneRule={onTuneRule} />);

    expect(screen.getByTestId('noisy-rule-rule-11')).toBeInTheDocument();
    expect(screen.queryByTestId('noisy-rule-rule-0')).not.toBeInTheDocument();
    expect(screen.queryByTestId('noisy-rule-rule-1')).not.toBeInTheDocument();

    const tuneLink = screen.getByTestId('tune-rule-rule-11');
    expect(tuneLink).toHaveAttribute('href', '/dashboard/rules/new?tune=rule-11');
    const bundleLink = screen.getByTestId('bundle-rule-rule-11');
    expect(bundleLink).toHaveAttribute('href', '/dashboard/rules/new?tune=rule-11&stormBundling=1');
    expect(bundleLink).toHaveTextContent('Add storm bundling');

    fireEvent.click(tuneLink);
    expect(onTuneRule).toHaveBeenCalledWith(expect.objectContaining({ id: 'rule-11' }));
  });

  it('shows a storm-bundling badge for rules that already bundle storms', () => {
    render(<UsageQuotaConsole data={makeData()} referenceDate={REFERENCE_DATE} />);
    const row = screen.getByTestId('noisy-rule-r-mid');
    expect(row).toHaveTextContent('Storm bundling on');
    expect(screen.getByTestId('bundle-rule-r-noisy')).toHaveTextContent('Add storm bundling');
  });
});
