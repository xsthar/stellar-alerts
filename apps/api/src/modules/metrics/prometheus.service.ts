/**
 * Prometheus metrics service for Stellar Alerts.
 * Exports counters, histograms, and gauges for ingestion lag, queue latency, and delivery SLOs.
 * 
 * Hand-rolled Prometheus exposition format (dependency-free, like webhook-metrics.ts).
 */

/** Delivery provider types tracked separately. */
export type DeliveryProvider = 'webhook' | 'telegram' | 'email' | 'discord' | 'slack';

/** Terminal outcome of a delivery attempt. */
export type DeliveryOutcome = 'delivered' | 'failed' | 'skipped';

/** Histogram bucket boundaries (milliseconds for latency, seconds for lag). */
const LATENCY_BUCKETS_MS = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000];
const LAG_BUCKETS_SECONDS = [1, 5, 10, 30, 60, 300, 600, 1800, 3600];
const ORACLE_STALENESS_BUCKETS_SECONDS = [10, 30, 60, 120, 300, 600, 900, 1800, 3600];

/**
 * Lightweight histogram tracking for Prometheus metrics.
 */
class Histogram {
  private readonly series = new Map<
    string,
    { counts: number[]; sum: number; count: number }
  >();

  constructor(
    readonly name: string,
    readonly help: string,
    private readonly bounds: readonly number[],
  ) {}

  observe(labels: string, value: number): void {
    if (!Number.isFinite(value)) return;

    let entry = this.series.get(labels);
    if (!entry) {
      entry = { counts: new Array(this.bounds.length).fill(0), sum: 0, count: 0 };
      this.series.set(labels, entry);
    }

    entry.sum += value;
    entry.count += 1;
    for (let i = 0; i < this.bounds.length; i++) {
      if (value <= this.bounds[i]) {
        entry.counts[i] += 1;
      }
    }
  }

  render(): string[] {
    const lines: string[] = [
      `# HELP ${this.name} ${this.help}`,
      `# TYPE ${this.name} histogram`,
    ];

    if (this.series.size === 0) {
      return lines;
    }

    for (const [labels, entry] of this.series) {
      const withBound = (bound: string) =>
        labels ? `${labels},le="${bound}"` : `le="${bound}"`;

      for (let i = 0; i < this.bounds.length; i++) {
        lines.push(
          `${this.name}_bucket{${withBound(String(this.bounds[i]))}} ${entry.counts[i]}`,
        );
      }
      lines.push(`${this.name}_bucket{${withBound('+Inf')}} ${entry.count}`);

      const sumSuffix = labels ? `_sum{${labels}}` : '_sum';
      const countSuffix = labels ? `_count{${labels}}` : '_count';
      lines.push(`${this.name}${sumSuffix} ${entry.sum}`);
      lines.push(`${this.name}${countSuffix} ${entry.count}`);
    }

    return lines;
  }

  reset(): void {
    this.series.clear();
  }
}

/**
 * Lightweight counter for Prometheus metrics.
 */
class Counter {
  private readonly values = new Map<string, number>();

  constructor(
    readonly name: string,
    readonly help: string,
  ) {}

  increment(labels: string, value: number = 1): void {
    this.values.set(labels, (this.values.get(labels) ?? 0) + value);
  }

  render(): string[] {
    const lines: string[] = [
      `# HELP ${this.name} ${this.help}`,
      `# TYPE ${this.name} counter`,
    ];
    for (const [labels, value] of this.values) {
      lines.push(labels ? `${this.name}{${labels}} ${value}` : `${this.name} ${value}`);
    }
    return lines;
  }

  reset(): void {
    this.values.clear();
  }
}

/**
 * Lightweight gauge for Prometheus metrics.
 */
class Gauge {
  private readonly values = new Map<string, number>();

  constructor(
    readonly name: string,
    readonly help: string,
  ) {}

  set(labels: string, value: number): void {
    this.values.set(labels, value);
  }

  render(): string[] {
    const lines: string[] = [
      `# HELP ${this.name} ${this.help}`,
      `# TYPE ${this.name} gauge`,
    ];
    for (const [labels, value] of this.values) {
      lines.push(labels ? `${this.name}{${labels}} ${value}` : `${this.name} ${value}`);
    }
    return lines;
  }

  reset(): void {
    this.values.clear();
  }
}

/**
 * Main Prometheus metrics collector for Stellar Alerts.
 */
export class PrometheusMetricsService {
  // Ledger ingestion lag histogram (seconds)
  private ledgerLagHistogram = new Histogram(
    'stellar_alerts_ledger_lag_seconds',
    'Ledger ingestion lag in seconds (delay between on-chain ledger and local processing)',
    LAG_BUCKETS_SECONDS,
  );

  // Queue latency histogram (milliseconds)
  private queueLatencyHistogram = new Histogram(
    'stellar_alerts_queue_latency_milliseconds',
    'Queue processing latency from enqueue to dispatch in milliseconds',
    LATENCY_BUCKETS_MS,
  );

  // Delivery attempt duration histogram (milliseconds)
  private deliveryDurationHistogram = new Histogram(
    'stellar_alerts_delivery_duration_milliseconds',
    'Notification delivery attempt duration in milliseconds, grouped by provider',
    LATENCY_BUCKETS_MS,
  );

  // Delivery attempt counter by outcome
  private deliveryCounterByOutcome = new Counter(
    'stellar_alerts_delivery_attempts_total',
    'Total notification delivery attempts by provider and outcome',
  );

  // Queue depth gauge (jobs waiting)
  private queueDepthGauge = new Gauge(
    'stellar_alerts_queue_depth_jobs',
    'Current number of jobs waiting in queue',
  );

  // Active workers gauge
  private activeWorkersGauge = new Gauge(
    'stellar_alerts_active_workers_count',
    'Number of active worker instances/pods',
  );

  // Per-worker concurrency gauge (driven by the adaptive worker scaler)
  private workerConcurrencyGauge = new Gauge(
    'stellar_alerts_worker_concurrency',
    'Current worker concurrency (jobs processed in parallel) by worker pool',
  );

  // SLO success rate gauge (delivery success % per provider, last 1h window)
  private deliverySloGauge = new Gauge(
    'stellar_alerts_delivery_slo_success_rate',
    'Delivery success rate (%) for SLO tracking, grouped by provider (1h window)',
  );

  // Oracle latency / staleness histogram (seconds)
  private oracleStalenessHistogram = new Histogram(
    'stellar_alerts_oracle_staleness_seconds',
    'Staleness of on-chain decentralized oracle feeds in seconds',
    ORACLE_STALENESS_BUCKETS_SECONDS,
  );

  // Oracle price divergence gauge (%)
  private oracleDivergenceGauge = new Gauge(
    'stellar_alerts_oracle_price_divergence_percent',
    'Price divergence percentage between on-chain oracle and CEX benchmark',
  );

  // Oracle checks counter
  private oracleChecksCounter = new Counter(
    'stellar_alerts_oracle_checks_total',
    'Total number of on-chain oracle health checks by oracle provider, asset, and status',
  );

  // ── Disaster Recovery health gauges (#1182) ───────────────────────────────
  private drRpoLagGauge = new Gauge(
    'stellar_alerts_dr_rpo_lag_seconds',
    'Disaster recovery replication RPO lag in seconds, grouped by region',
  );

  private drLedgerLagGauge = new Gauge(
    'stellar_alerts_dr_ledger_lag_ledgers',
    'Disaster recovery replication lag in ledgers (primary vs standby)',
  );

  private drFencingEpochGauge = new Gauge(
    'stellar_alerts_dr_fencing_epoch',
    'Current monotonic DR leadership fencing epoch',
  );

  private drRegionLeadershipGauge = new Gauge(
    'stellar_alerts_dr_region_leader',
    '1 for the region currently holding DR leadership, 0 for standby regions',
  );

  /**
   * Record ingestion lag (seconds from on-chain ledger to local processing).
   */
  recordLedgerLag(lagSeconds: number, source: string = 'horizon'): void {
    this.ledgerLagHistogram.observe(`source="${source}"`, lagSeconds);
  }

  /**
   * Record queue latency (milliseconds from enqueue to dispatch).
   */
  recordQueueLatency(latencyMs: number, queueName: string = 'notifications'): void {
    this.queueLatencyHistogram.observe(`queue="${queueName}"`, latencyMs);
  }

  /**
   * Record delivery attempt duration and outcome.
   */
  recordDeliveryAttempt(
    durationMs: number,
    provider: DeliveryProvider,
    outcome: DeliveryOutcome,
  ): void {
    const labels = `provider="${provider}",outcome="${outcome}"`;
    this.deliveryDurationHistogram.observe(labels, durationMs);
    this.deliveryCounterByOutcome.increment(labels);
  }

  /**
   * Update queue depth gauge (jobs waiting).
   */
  setQueueDepth(depth: number, queueName: string = 'notifications'): void {
    this.queueDepthGauge.set(`queue="${queueName}"`, depth);
  }

  /**
   * Update active worker count.
   */
  setActiveWorkers(count: number): void {
    this.activeWorkersGauge.set('', count);
  }

  /**
   * Update a worker pool's current concurrency.
   */
  setWorkerConcurrency(worker: string, concurrency: number): void {
    if (!Number.isFinite(concurrency)) return;
    this.workerConcurrencyGauge.set(`worker="${worker}"`, concurrency);
  }

  /**
   * Update delivery SLO success rate for a provider (0-100).
   * Typically computed over a 1-hour sliding window.
   */
  setDeliverySloRate(provider: DeliveryProvider, successRatePercent: number): void {
    this.deliverySloGauge.set(`provider="${provider}"`, successRatePercent);
  }

  /**
   * Record oracle staleness/latency (seconds since last oracle update).
   */
  recordOracleLatency(provider: string, asset: string, latencySeconds: number): void {
    this.oracleStalenessHistogram.observe(`provider="${provider}",asset="${asset}"`, latencySeconds);
  }

  /**
   * Record oracle price divergence percentage relative to CEX benchmark.
   */
  recordOracleDivergence(provider: string, asset: string, divergencePercent: number): void {
    this.oracleDivergenceGauge.set(`provider="${provider}",asset="${asset}"`, divergencePercent);
  }

  /**
   * Increment oracle checks counter by status (e.g. 'ok', 'stale', 'divergent', 'error').
   */
  incrementOracleChecks(provider: string, asset: string, status: 'ok' | 'stale' | 'divergent' | 'error' | string): void {
    this.oracleChecksCounter.increment(`provider="${provider}",asset="${asset}",status="${status}"`);
  }

  /** Update DR replication RPO lag in seconds for a region (e.g. 'standby'). */
  setDrRpoLagSeconds(region: string, seconds: number): void {
    if (!Number.isFinite(seconds)) return;
    this.drRpoLagGauge.set(`region="${region}"`, Math.max(0, seconds));
  }

  /** Update DR replication lag in ledgers for a region. */
  setDrLedgerLag(region: string, ledgers: number): void {
    if (!Number.isFinite(ledgers)) return;
    this.drLedgerLagGauge.set(`region="${region}"`, Math.max(0, ledgers));
  }

  /** Update the current monotonic fencing epoch. */
  setDrFencingEpoch(epoch: number): void {
    if (!Number.isFinite(epoch)) return;
    this.drFencingEpochGauge.set('', epoch);
  }

  /** Mark a region as leader (1) and every other tracked region as standby (0). */
  setDrRegionLeadership(activeRegion: string, regions: string[] = ['primary', 'secondary']): void {
    const all = new Set([...regions, activeRegion]);
    for (const region of all) {
      this.drRegionLeadershipGauge.set(`region="${region}"`, region === activeRegion ? 1 : 0);
    }
  }

  /**
   * Render all metrics in Prometheus text exposition format.
   */
  render(): string {
    return [
      this.ledgerLagHistogram.render().join('\n'),
      '',
      this.queueLatencyHistogram.render().join('\n'),
      '',
      this.deliveryDurationHistogram.render().join('\n'),
      '',
      this.deliveryCounterByOutcome.render().join('\n'),
      '',
      this.queueDepthGauge.render().join('\n'),
      '',
      this.activeWorkersGauge.render().join('\n'),
      '',
      this.workerConcurrencyGauge.render().join('\n'),
      '',
      this.deliverySloGauge.render().join('\n'),
      '',
      this.oracleStalenessHistogram.render().join('\n'),
      '',
      this.oracleDivergenceGauge.render().join('\n'),
      '',
      this.oracleChecksCounter.render().join('\n'),
      '',
      this.drRpoLagGauge.render().join('\n'),
      '',
      this.drLedgerLagGauge.render().join('\n'),
      '',
      this.drFencingEpochGauge.render().join('\n'),
      '',
      this.drRegionLeadershipGauge.render().join('\n'),
      '',
    ].join('\n');
  }

  /**
   * Reset all metrics (for testing).
   */
  reset(): void {
    this.ledgerLagHistogram.reset();
    this.queueLatencyHistogram.reset();
    this.deliveryDurationHistogram.reset();
    this.deliveryCounterByOutcome.reset();
    this.queueDepthGauge.reset();
    this.activeWorkersGauge.reset();
    this.workerConcurrencyGauge.reset();
    this.deliverySloGauge.reset();
    this.oracleStalenessHistogram.reset();
    this.oracleDivergenceGauge.reset();
    this.oracleChecksCounter.reset();
    this.drRpoLagGauge.reset();
    this.drLedgerLagGauge.reset();
    this.drFencingEpochGauge.reset();
    this.drRegionLeadershipGauge.reset();
  }
}

// Singleton instance
export const prometheusMetricsService = new PrometheusMetricsService();
