# Misty statistics

Start the local pilot with `python3 scripts/bootstrap.py`, then run:

```sh
docker compose -f compose.yaml -f compose.rollups.yaml up -d rollup-pilot
docker compose -f compose.yaml -f compose.rollups.yaml logs rollup-pilot
```

The worker reads the existing Core SQL API and writes batches to its line protocol API. Every 15 minutes it recomputes completed UTC start hours that are still open to corrections. The default enrollment starts in the UTC hour when the worker first runs. To include an earlier fixture, set `ROLLUP_SINCE_UTC` on the **first** invocation. For example:

```sh
docker compose -f compose.yaml -f compose.rollups.yaml run --rm -e ROLLUP_SINCE_UTC=2026-12-11T10:00:00Z rollup-pilot python -m rollups tick
```

This enrolls `misty/pilot/synthetic`. The optional staging worker enrolls `misty/staging/synthetic`. Only the production profile enrolls `misty/production/live` and emits daily rows. Start `rollup-production` after enabling a real Misty producer with those credentials. The first production day expects all 24 hours, so enrollment partway through the day yields partial coverage. Other services need their own versioned workload and affected-workload definitions.

## Synthetic staging

Use [a dedicated staging installation](../ops/README.md#pin-each-installation). Persist and load its `.lighthouse/host.env` before bootstrap and every maintenance session. Keep enrollment, ticks, token changes and Compose outside [cold backup windows](../ops/README.md#daily-backup). Never share production intake. Approved MCP readers can query all environments in one installation. A stalled staging outbox can block the shared drain until production inputs expire, permanently leaving production coverage partial.

After bootstrap, run these commands from that checkout. Set the first enrollment hour to the UTC start hour of the earliest synthetic recording to include. The example selects the previous hour.

```sh
set -a
. ./.lighthouse/host.env || exit 1
set +a
python3 scripts/producer.py add misty staging
staging_hour=$(python3 -c 'from datetime import datetime,timedelta,timezone; print((datetime.now(timezone.utc)-timedelta(hours=1)).strftime("%Y-%m-%dT%H:00:00Z"))')
docker compose -f compose.yaml -f compose.rollups.yaml -f "$LIGHTHOUSE_HOST_FILE" run --rm -e ROLLUP_SINCE_UTC="$staging_hour" rollup-staging python -m rollups tick
docker compose -f compose.yaml -f compose.rollups.yaml -f "$LIGHTHOUSE_HOST_FILE" up -d rollup-staging
```

Keep the generated credential in private runtime configuration and use it only for synthetic Misty observations. Intake derives the producer and environment from the token and rejects the whole batch if any record omits `traffic` or supplies a value other than `synthetic`. The producer is responsible for generating synthetic inputs. Never relabel real activity. Leave `ROLLUP_SINCE_UTC` unset on later runs to resume `lighthouse-staging.sqlite` under the configured rollup state directory.

`pilot/verify.py` queries only the pilot environment. For staging, check [the incident queries](../gateway/context/lighthouse.md#find-a-recording) with `env=staging` and `traffic=synthetic`. For hourly statistics, use those values in **both** filters of the example below. After the first completed hour, verify the observed, affected and unknown totals against the fixture. The staging worker never reads or publishes daily totals and cannot export a monthly archive. Coverage stays unknown without independent evidence.

To disable staging, stop the producer’s export, revoke its token with `python3 scripts/producer.py revoke misty staging` and run `docker compose -f compose.yaml -f compose.rollups.yaml -f "$LIGHTHOUSE_HOST_FILE" stop rollup-staging`. Revocation recreates intake. Already accepted observations remain subject to normal delivery and expiry. Preserve the cursor for a later restart. After recovery [verify the staging cursor and permissions](../ops/README.md#verify-the-restored-staging-cursor) before resuming.

## How the counts work

Bootstrap creates the timeline table and all columns used for correlation and gap detection.
If any are unavailable the tick fails before publishing counts or advancing the cursor.
On resume the worker and backup receiver both check the cursor's UTC hour and
day boundaries. The next day must fall between the enrollment day's midnight
and the next unfinalized hour. The worker also stops if that hour is in the
future. Check the clock and restore matching state before restarting.

Each successful scan checkpoints fingerprints of the relevant receipts in the
stream's SQLite cursor before writing hourly revisions. The worker stops if a
previously seen receipt changes or disappears while its source hour is fully
retained. A new receipt can still correct the result, even when delivery is
out of order. A newly discovered earlier start can move a recording between
cohorts while preserving the original evidence. Only `operation=recording`
can establish a recording or its outcome. All Misty operations can report a gap
through the inclusive deadline for the gap's source hour.

The cursor stores hashes instead of plaintext recording and trace IDs. Each
tick retires ordinary receipt fingerprints as their source hours begin to expire.
Start fingerprints remain through expiry of their UTC day. A retry in the
timeline or cursor, or an outstanding intake reservation, can keep the
original owner across midnight even after both starts leave the timeline.
Owners expire no later than 14 days after the source hour.

Any recording marker with both a trace and a support reference can establish
a link. The cursor stores the earliest acceptance for each pair of hashes
in each UTC source hour. A trace-only outcome requires exactly one eligible
reference. At least one link for that reference must be accepted by the
start hour's inclusive correction deadline and have a source hour at or
after that deadline minus 14 days. This includes the entire boundary hour.
Keeping both times together prevents a late retry from extending an expired
conflict. Links expire once the oldest visible cohort can no longer use them,
up to 15 days after each source hour.

The worker checks ownership at the end of the scan. Elapsed time includes the
intake drain and all other reads before the timeline query completes. An hour
that starts expiring during that interval cannot gain verified coverage.
A frozen hour retains its
previous counts. A start delivered after that freeze cannot move work out of
another hour into the frozen result. When a write fails, only an hourly result
that reached Core can claim an expired reference. If more distinct references
claim an expired hour than its stored total supports, publication stops with
`ambiguous recording ownership`. Restore the matching cursor and hourly data.
Budget cursor and backup space for the busiest week of receipt fingerprints,
up to two weeks of starts, up to 15 days of distinct hourly trace associations,
late event hashes pending expiry or publication (at most 30 days) and
one revision per hourly result in the recovery scan. The scan normally spans
two weeks. Catch-up is bounded by the 30-day hourly retention. SQLite can
retain peak file size.

Existing cursors gain any missing history tables on their first successful scan. During
upgrade the worker can check prior start counts, reported gaps and finalized
hours, but it cannot prove individual receipts already lost before that scan.
An earlier development version kept one row per trace and reference pair.
The worker rebuilds those links by hour only when the timeline still contains
the saved acceptance and latest source hour. If either is missing, the tick
stops and leaves the cursor intact. Restore a matching snapshot with the
original evidence before resuming. Disposable rehearsals can instead start
with a new database prefix and cursor. A progress-only cursor has no trace
links to migrate. Upgrade with a known-good timeline and back
up the cursor with Core. Run the first upgraded tick before the earliest
start in any still-open UTC day expires. A legacy cursor lacks the identities
needed to deduplicate later starts against already missing references.
If that window has passed, check
the affected day against an intact recovery point before resuming. The tick
reports `evidence_count`, `trace_count`, `head_count` and `late_count` for retained
receipt fingerprints, trace links, hourly checkpoints and late event hashes.
Investigate a failed tick, stale checkpoint
or unexpected drop in these counts. A missing cursor cannot enroll over retained
hourly or production daily results. Restore the matching checkpoint instead.
Restore the schema **and its data** before resuming. Recreating an empty table after data
loss cannot establish coverage. A successful query on an initialized, quiet stream can
return zero observations. Coverage still requires independent evidence. The worker
advances past writes only on the pinned Core write API's empty HTTP 204 response.
The worker contacts Core and intake directly, without environment proxies or redirects.
A drain response must be HTTP 200 with an unambiguous JSON pending count and oldest
arrival. Invalid framing or conflicting fields fail the tick before finalization.

The frozen definition is in [misty.voice_loss.v1.txt](definitions/misty.voice_loss.v1.txt). A recording counts once per distinct support reference, belongs to its earliest capture start, and uses that start's deployment. A later observation with only a trace ID may be joined when that trace maps to exactly one recording by that start hour’s inclusive correction deadline. A reference first accepted after the deadline can neither establish nor invalidate the join, even when the first rollup runs late. A successful drain resolves the capture outcome. A positive voice-loss observation takes precedence. The worker can report an observed recording even if saving or posting the link was never observed.

Hourly totals and deployment rows reside in `lighthouse_hourly.workload_hours`.
One revision contains all breakdowns for that hour. A host-local per-stream lock
serializes retries. Writes disable partial acceptance. The worker validates the
latest revision's metadata, unique deployments and summed counts, and recomputes
the digest from all rows before reusing it. It reads back the retained final
hours from Core before publishing a permanent day. A missing or inconsistent
revision stops publication. The cursor records revision numbers and digests
after an acknowledged write or a validated read. A complete newer revision
can survive a lost acknowledgment. A missing, older or altered checkpointed
revision stops the tick even if the surviving rows are internally consistent.
Restore the full revision and cursor from a matching recovery point before
retrying. The digest detects inconsistent data and cannot
authenticate a replacement written with a new digest.

A changed deployment can disappear from a later revision. Select the latest
revision **across the full stream and hour** before reading deployments.

```sql
WITH latest AS (
  SELECT time, MAX(revision) AS revision
  FROM workload_hours
  WHERE producer='misty' AND environment='pilot' AND traffic='synthetic'
    AND metric='misty.voice_loss.v1'
    AND time >= '2026-12-11T00:00:00Z' AND time < '2026-12-12T00:00:00Z'
  GROUP BY time
)
SELECT h.time, h.deployment, h.observed, h.affected, h.unknown_outcome,
       h.coverage_complete, h.coverage_reason, h.final
FROM workload_hours AS h JOIN latest AS l ON h.time=l.time AND h.revision=l.revision
WHERE h.producer='misty' AND h.environment='pilot' AND h.traffic='synthetic'
  AND h.metric='misty.voice_loss.v1' AND h.kind='deployment'
ORDER BY h.time, h.deployment
```

Use `kind='total'` to read the hourly totals. In `lighthouse_daily.service_days`, one immutable row per service and UTC day contains `observed`, `affected`, `unknown_outcome`, `complete_hours`, `expected_hours`, `partial`, and `metric_version`. Divide summed affected by summed observed over the same service, metric version, and dates. A zero denominator yields an undefined rate.

The production cursor advances only after reading back a valid daily result
and checks the last committed day on restart. Even after hourly retention
expires, a stored day must have valid counts, coverage, date and metric version.
Restore any missing or damaged committed day from a matching backup. Use the
monthly archive verifier for a full historical check.

The inclusive acceptance cutoff is six days after the end of the UTC start hour. A retry keeps its first acceptance timestamp. Before finalizing, the worker checks intake's durable timeline outbox through the cutoff and reads Core after that barrier. It holds the hour open for outstanding deliveries. If the seven-day timeline expires, the worker marks the result partial and retains the last provisional counts it can substantiate. A long outage can outlast hourly retention. Such days use surviving final hours and explicitly record missing coverage.

`lighthouse_hourly.late_arrivals` counts distinct late starts and linked outcomes
per start hour while the worker can identify the recording. They leave finalized
counts intact. The cursor checkpoints event ID hashes each scan. While intake
has outstanding deliveries through the deadline, the worker can still correct
a provisional assignment or discard a now ambiguous trace link. It publishes
the cumulative count only after the cohort closes.

At expiry the worker preserves IDs already seen. If a correction was interrupted,
surviving evidence can still move a pending ID to its confirmed start hour. When
the supporting receipts have all expired, the diagnostic retains its last known
hour, which can differ from the frozen aggregate. Once the entire start hour
expires, the next tick retires the hashes after confirming the count in Core.
Failed writes can retry until the 30-day hourly cutoff.

Upgrade before the first receipt in the affected hour expires when exact late
counts matter. Older cursors stored no late IDs. If receipts have already
expired at upgrade, the worker keeps the larger of the published count and the
distinct IDs it can still establish. It cannot correct attribution or recover
individual IDs from an older published total alone.

An operator can certify an hour in `lighthouse_hourly.coverage_hours` after auditing continuous independent producer and pipeline telemetry and drop counts. Use UTC hour start as `time`, tags `producer`, `environment`, `traffic`, and Boolean fields `producer_continuous`, `pipeline_continuous`, `no_drops`. The worker requires all three and overrides positive attestations when it observes reported drops, export failures or a start without a recording reference. Sparse heartbeat signals and empty hours produce unknown coverage by default. The pilot has no automatic source of positive attestations.

## Monthly archive

The first automatic export starts at enrollment. Each successful copy moves
`next_archive` to the start of the next UTC month. The production worker,
exporter and backup receiver reject a saved position before or at enrollment,
between month boundaries or ahead of the completed daily results. The worker
checks before daily catch-up so a bad position cannot skip an unexported
month. If this check fails, verify the last off-site copy and restore a
consistent cursor.

A closed month exports once the permanent database contains every enrolled UTC day, including partial days. The first month starts on the first enrolled day, recorded in its manifest. A month directory contains `daily.csv`, one definition text file per metric version, and a SHA-256 manifest with the month and expected row count. Re-exporting compares against the existing archive. Verification checks the calendar, distinct day keys, coverage flags, counts, definitions and checksums and reproduces the summed numerator, denominator and coverage.

```sh
docker compose -f compose.yaml -f compose.rollups.yaml run --rm rollup-production python -m rollups archive 2026-12 /archive
python3 -m rollups verify .lighthouse/archives/2026-12
```

For automatic monthly export, mount the club-owned destination outside TT and NVIDIA on the host. Set `LIGHTHOUSE_ARCHIVE_DIR` to that mount and `ROLLUP_ARCHIVE_OUTPUT=/archive` before starting the production service. Verify the remote filesystem and **provision an empty regular file named `.lighthouse-archive` on that remote volume** before enabling or upgrading the worker. Keep the underlying local mountpoint empty. The automatic worker requires both settings and checks the marker before and after copying. The default local bind `.lighthouse/archives` remains available for manual rehearsals.

Only one background export runs per worker. Corrections continue while it copies. A missing marker or a failed verification leaves that month pending for retry. Monitor `monthly archive failed`, check the last completed month and run the verifier against an independent read of the off-site directory. A marker helps detect an absent mount. Only independent verification confirms the copy reached club storage. Recheck older months exported before this safeguard and use the manual command above to fill any gaps. Use `LIGHTHOUSE_ROLLUP_STATE` to place the per-stream SQLite cursors on TT’s dedicated filesystem. Back up those cursors (local default `.lighthouse/rollups`), the tier databases and the frozen definition files in the same recovery point. Preserve all month directories indefinitely.

## Tests

```sh
python3 -m unittest rollups.test_rollups rollups.test_archive_recovery rollups.test_responses
python3 -m rollups.retention_check
```

The second command requires local Docker and starts its own ephemeral Core 3.12.3 container with a temporary token and loopback-only port. It uses capture observations from the retry, interrupted and delayed fixtures, moves their starts just before UTC midnight, and drives the correction clock on an isolated production-shaped stream. It checks actual Core query-time expiry for raw and timeline tiers, verifies the 1/3 hourly and daily counts, and removes the disposable container. It also exports a full historical month after hourly expiry and reproduces its counts in a separate verifier process. It normally takes around two minutes.
