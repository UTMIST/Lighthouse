# Lighthouse telemetry

Lighthouse stores operational events in four InfluxDB databases. Use half-open UTC intervals, a producer and an environment in incident queries. Call list_tables and describe_table first. InfluxDB creates columns on first write, so optional columns can be absent entirely in a new deployment.

| Database | Table | Source-time horizon | Contents |
| --- | --- | --- | --- |
| lighthouse_raw | logs | 48 hours | Accepted operational fields at event granularity |
| lighthouse_timeline | logs | 7 days | Compact incident and correlation fields |
| lighthouse_hourly | workload_hours | 30 days | Recording cohorts by UTC start hour and initial deployment |
| lighthouse_daily | service_days | Indefinite | Production service counts and coverage by UTC day |

Use the richest available tier for each disjoint interval. Source time is `time`. `accepted_ns` is intake's first accepted arrival in Unix nanoseconds. `producer` and `environment` scope `event_id`. `component`, `operation`, `event_name`, `outcome`, `deployment` and `traffic` describe the observation. `trace_id`, `span_id`, `parent_span_id`, `support_ref`, and Rain's `cluster` and `job_id` identify the investigation. Inspect raw link fields when available. Equivalent deliveries reuse event IDs and timestamps.

## Find a recording

Pass actual UTC bounds and the dated support reference from the fixture replay in query_sql's params object. Use environment=pilot and traffic=synthetic for the local replay.

```sql
SELECT time, producer, event_id, trace_id, deployment
FROM logs
WHERE producer = 'misty' AND environment = $env AND support_ref = $ref
  AND time >= CAST($start AS TIMESTAMP) AND time < CAST($end AS TIMESTAMP)
ORDER BY time, producer, event_id LIMIT 100
```

Use the returned trace and a narrower interval to reconstruct the sequence. Preserve the UTC interval, producer, environment, event ID and deployment when reporting specific events.

```sql
SELECT time, producer, environment, event_id, component, event_name, deployment
FROM logs
WHERE producer = 'misty' AND environment = $env AND trace_id = $trace
  AND time >= CAST($start AS TIMESTAMP) AND time < CAST($end AS TIMESTAMP)
ORDER BY time, producer, event_id LIMIT 200
```

For a Rain job use producer, environment, cluster and job_id together. If the result is capped, page after the last ordered tuple within the same interval or narrow the interval. Check recording capture, document save, and link delivery independently. A posted link can coexist with capture.voice_lost.

## Attribute proxy usage

Creditor emits one `proxy.request` event per authenticated, completed request.
The Lighthouse producer credential supplies `producer` and `environment`;
`username` is the proxy's configured user label. `provider`, `purpose`,
`http_method`, `http_status`, `outcome`, and `duration_ms` describe the request.
Sum `request_count` for request totals. Optional `estimated_quota_units` and
`quota_unit` fields will be present only after an estimator is implemented.
These events do not include proxy tokens, request bodies, or query strings.
Proxy events currently remain in the seven-day timeline only; there is no
permanent Creditor usage rollup.

```sql
SELECT username, provider, purpose, SUM(request_count) AS requests
FROM logs
WHERE producer = 'creditor' AND environment = $env
  AND event_name = 'proxy.request'
  AND time >= CAST($start AS TIMESTAMP) AND time < CAST($end AS TIMESTAMP)
GROUP BY username, provider, purpose
ORDER BY username, provider, purpose
```

## Count affected recordings

The hourly metric is misty.voice_loss.v1. `observed` counts distinct recordings with capture.started. `affected` counts starts with capture.voice_lost. `unknown_outcome` counts starts missing capture.drained and capture.voice_lost. Coverage records observed gaps independently. Attribute recordings to the start hour and initial deployment. Select the greatest revision for the whole cohort before filtering by deployment. Read either kind=total or kind=deployment. This bounded lookup returns deployment-level counts for one hour.

```sql
WITH cohort AS (
  SELECT * FROM workload_hours
  WHERE producer = 'misty' AND environment = $env AND traffic = $traffic
    AND metric = 'misty.voice_loss.v1'
    AND time = CAST($hour AS TIMESTAMP)
)
SELECT time, deployment, observed, affected, unknown_outcome, coverage_complete, final
FROM cohort
WHERE revision = (SELECT MAX(revision) FROM cohort) AND kind = 'deployment'
ORDER BY deployment
```

For long trends, query one permanent service row per UTC day.

```sql
SELECT time, producer, observed, affected, unknown_outcome, complete_hours, expected_hours, partial, metric_version
FROM service_days
WHERE producer = 'misty' AND time >= CAST($start AS TIMESTAMP) AND time < CAST($end AS TIMESTAMP)
ORDER BY time
```

Sum affected and observed across a common interval before dividing. Report unknown outcomes and coverage alongside the numerator and denominator. A zero denominator gives an undefined rate. A missing daily row means unknown coverage. Synthetic pilot traffic stays out of the permanent service series.

## Establish coverage

Search the same interval for telemetry.heartbeat, telemetry.dropped, telemetry.export_failed and positive dropped_before counts. Check the relevant producer and component. Missing heartbeat instrumentation or missing intervals give unknown coverage. The upstream health_check describes the database. For every query preserve row_count, completeness, warnings, and any cap or interruption metadata. Separate a successful empty interval from an error.
