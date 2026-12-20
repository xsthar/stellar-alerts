# Disaster Recovery Failover & Drill Runbook

Stellar Alerts guarantees an institutional Recovery Point Objective (RPO) of
**< 30 seconds** and a Recovery Time Objective (RTO) of **< 2 minutes** for a
full primary-region outage.

## Architecture

```
                 fencing epoch (monotonic, PostgreSQL `dr_lease_state`)
                               │
   PRIMARY region workers ─────┼────► dispatch only while epoch === local epoch
                               │
   SECONDARY region standby ───┴────► promote() increments epoch atomically
```

### Fencing lease (`apps/api/src/lib/dr-lease.ts`)

- `DrLeaseCoordinator` holds the region's local fencing epoch.
- Promotion performs one atomic PostgreSQL statement:
  `INSERT ... ON CONFLICT DO UPDATE SET epoch = epoch + 1 ... RETURNING`.
  Concurrent promotions serialize in the database and can never issue the
  same epoch twice.
- Every dispatch runs through `coordinator.dispatch(task)`. Before calling
  `task`, the coordinator re-reads the current epoch. If a higher epoch has
  been issued (standby promoted), the stale worker returns
  `{ dispatched: false, reason: 'stale_epoch' }` and never invokes `task`.
- If the lease store is unreachable, dispatch **fails closed** with
  `reason: 'lease_unavailable'` — duplicate delivery is worse than a short
  delay.
- Tests and single-process development use `InMemoryDrLeaseStore`
  (`DR_LEASE_STORE=memory`, `NODE_ENV=test` or `VITEST`).

### RPO lag measurement

`measureRpoLag(primary, standby)` compares the latest ledger sequence
ingested in the primary region with the latest ledger replicated in standby.
The default source reads `IngestionCursor.pagingToken` (Stellar paging tokens
encode `ledger * 2^32 + opIndex`). Ledger lag is converted to seconds at the
Stellar close time (5s per ledger) and compared to the 30s RPO target.

Prometheus gauges exposed on `/metrics`:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `stellar_alerts_dr_rpo_lag_seconds` | `region` | Replication RPO lag in seconds |
| `stellar_alerts_dr_ledger_lag_ledgers` | `region` | Replication lag in ledgers |
| `stellar_alerts_dr_fencing_epoch` | — | Current monotonic fencing epoch |
| `stellar_alerts_dr_region_leader` | `region` | `1` for leader region, `0` for standby |

## Failover flow (`scripts/dr-failover.ts`)

1. `monitorAndFailover` probes the primary PostgreSQL endpoint every
   `healthCheckTimeoutMs` (5s). After `maxConsecutiveFailures` (3) failed
   probes (~15s), promotion starts.
2. `triggerFailover` calls `coordinator.promote()` first, issuing the new
   fencing epoch and fencing every old-primary worker.
3. Only then does it switch `DATABASE_URL` to the standby and point
   `REDIS_URL` at the secondary Redis.
4. The exposed `/metrics` DR gauges show the new epoch and standby RPO lag.

## Game-day drill (`--dry-run`)

Run the non-destructive drill before any real failover exercise:

```bash
npx tsx scripts/dr-failover.ts --dry-run
```

The drill validates three things and **never** changes `DATABASE_URL`,
`REDIS_URL` or the active DR region:

1. **Standby database readiness** — `SELECT 1` against
   `SECONDARY_DATABASE_URL` within the configured timeout.
2. **Redis failover readiness** — connects to `SECONDARY_REDIS_URL` and
   requires a `PONG` reply.
3. **Fencing token transition** — in an isolated in-memory lease store it
   promotes a simulated old primary (epoch 1), promotes the standby (epoch 2),
   asserts the old primary's next dispatch aborts with `stale_epoch`, and
   asserts the standby dispatches successfully.

Exit code is `0` only when all three checks pass; JSON output contains the
epoch transition and per-check timing.

Without `--dry-run` the script prints the current `DRStatus` JSON.

## Verification checklist

- [ ] `npx vitest run apps/api/src/lib/__tests__/dr-lease.test.ts` passes.
- [ ] `/metrics` contains `stellar_alerts_dr_*` gauges after a drill or RPO sample.
- [ ] After a simulated failover, a worker holding the previous epoch logs
      `Fencing epoch advanced; aborting further dispatch from this worker` and
      stops dispatching.
- [ ] `stellar_alerts_dr_rpo_lag_seconds` stays ≤ 30 in steady state.
