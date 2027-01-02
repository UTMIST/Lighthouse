# UTMIST Lighthouse

Lighthouse answers operational questions about Misty recordings through InfluxData’s read-only MCP server. Start with a recording reference to find evidence of voice loss, saving and link delivery. An interrupted or missing span leaves the outcome unknown. The first producer is a synthetic Misty pilot. The design also covers later enrollment of the website, Rain and Creditor. [Design and acceptance criteria](DESIGN.md)

## Run the local pilot

Use Docker Compose and Python 3.10 or later. Bootstrap creates fresh project credentials in the owner-only `.lighthouse/secrets` directory and checks effective retention in Core. Keep this directory private. To issue a credential for another enrolled producer, use `python3 scripts/producer.py add PRODUCER ENVIRONMENT` and store the generated token in that producer’s private runtime configuration. Use a separate Compose project and operator checkout for each installation. For [synthetic staging](rollups/README.md#synthetic-staging), follow the dedicated host setup before bootstrap. The following steps target the local pilot.

```sh
python3 scripts/bootstrap.py
docker compose -f compose.yaml -f compose.gateway.yaml build mcp-read-proxy mcp-stdio
python3 pilot/verify.py
```

The verification submits all four fixture cases twice through authenticated OTLP/HTTP. It queries both stored tiers through the nine upstream read-only tools, checks stable event IDs and first arrival, and uses the interrupted support reference to recover its trace. It also checks the missing finalization in the restart case. To replay only retry, interrupted and delayed, use `python3 pilot/replay.py`. Pass `--anchor` to either command to reproduce a run within the raw retention window. Source data comes from Misty’s pinned [recording fixture](https://github.com/UTMIST/Misty/blob/cc50cda06fb22393adedc9303d72dddf3cc86edc/scripts/telemetry/recording_fixture.py).

| Tier | Retention | Contents |
| --- | --- | --- |
| `lighthouse_raw` | 48 hours | Every accepted operational event, with allowlisted details |
| `lighthouse_timeline` | 7 days | Starts, transitions, outcomes and identifiers |
| `lighthouse_hourly` | 30 days | Revisioned counts by start hour and initial deployment |
| `lighthouse_daily` | Indefinite | Production service/day, observed, affected, unknown outcomes, coverage and metric version |

All Misty writers must send exactly one `X-Lighthouse-Environment` header matching
their registered token scope. For example, the pilot replay sends `pilot`, and the
Misty staging relay sends `staging`. Other producers omit the header. Missing,
duplicate or mismatched assertions fail with HTTP 403 before reservation.
The credential is authoritative even when log attributes claim another environment.
Pause existing Misty writers during upgrade, update intake and the writers together,
then verify the scoped pilot before enabling staging. Old intake ignores the header.

The seven-day timeline keeps every Misty [recording marker](https://github.com/UTMIST/Misty/blob/860dd08e2860beca9846e36eb5616a2a453cb672/packages/auth/platform_auth/telemetry_contract.json#L215-L255), including failures, uncertain outcomes and delivery acknowledgments. Acknowledgment of one step does not establish that a link or PDF was posted. Misty workflow marks with a positive `dropped_before` also stay on the timeline so that reported gaps can override a coverage attestation after raw expiry. The expanded policy applies to new Misty observations. It leaves the other producers’ retention unchanged. Retries preserve the original tier selection and first acceptance time, so earlier raw-only observations can still be missing from historical timelines.

Once raw data expires, a replay that lacks evidence of original timeline eligibility returns HTTP 422. This includes some previously acknowledged observations on older ledgers. See [ledger upgrade and rollback](ops/README.md#ledger-capacity-and-upgrades) before switching intake versions.

Start the rollup worker with enrollment covering your first fixture's UTC start hour. Otherwise enrollment begins in the current hour. Statistics for a completed hour remain open to corrections until six days after its end. Synthetic traffic stays in its own hourly stream. A shell running inside the operator checkout can initialize a fresh pilot using the preceding hour.

```sh
pilot_hour=$(python3 -c 'from datetime import datetime,timedelta,timezone; print((datetime.now(timezone.utc)-timedelta(hours=1)).strftime("%Y-%m-%dT%H:00:00Z"))')
docker compose -f compose.yaml -f compose.rollups.yaml run --rm -e ROLLUP_SINCE_UTC="$pilot_hour" rollup-pilot python -m rollups tick
docker compose -f compose.yaml -f compose.rollups.yaml up -d rollup-pilot
```

The intake, database and optional MCP gateway publish only on host loopback. Gateway sign-in uses the deployed Sign in with Misty service at `api.utmist.ca`. The service verifies email ownership and active membership. Lighthouse owns its infra allowlist and five-minute read tokens. Provision one Lighthouse-specific `gw_` key scoped to `auth:email` and `auth:status`. Client callback, gateway connection, email sign-in and revocation instructions are in the [gateway runbook](gateway/README.md). See the [rollup runbook](rollups/README.md) for coverage, enrollment and monthly off-site verification.

## Storage and recovery on TT and NVIDIA

[Pin each installation](ops/README.md#pin-each-installation) to its own project, capped filesystem, ports and private checkout. Load its `.lighthouse/host.env` before bootstrap and every maintenance session. If a fresh deployment already used Compose's default volumes, select a fresh project or perform a verified cold migration before opting into host bind mounts.

Docker stores image layers and container logs under its own data root. Include their measured footprint in the host allocation. Keep rotated log size/count bounded for every always-on service, or place the Docker data root for Lighthouse on its own budgeted filesystem. Intake samples actual free blocks from the data and ledger filesystems. It warns at 70%, pauses at 85% and resumes below 70%. Daily production summaries keep counts and coverage when individual logs expire. A backup retains a recovery point on its independent rotation schedule.

The backup sender stops the project's active rollup, intake, Collector, writer and database in order, streams their state under a deadline, and restarts them in reverse order. Producers use bounded queues or report drops during the pause. The receiver verifies an end-to-end SHA-256 manifest and the required enrolled cursor before rotating its two UTC daily recovery points. A failed candidate preserves earlier points. It includes the InfluxDB catalog/WAL and persisted data, identity ledger, rollup cursors and metric definitions. Keep producer credentials, the Core offline admin file and gateway configuration in the club’s private credential backup.

Run the following from **NVIDIA**, with its own trusted, noninteractive SSH identity for TT. Set the two paths to the actual installation and the root of a dedicated local NVIDIA filesystem. For a schedule, use the example systemd service and timer in [ops](ops/README.md). A source checkout is also needed on NVIDIA for the receiver. The pilot example below assumes an 8 GiB allocation. Follow the [backup isolation and scheduling rules](ops/README.md#daily-backup) before configuring any receiver.

```sh
set -o pipefail
ssh -o BatchMode=yes -o StrictHostKeyChecking=yes lighthouse-tt-backup 'cd ~/lighthouse-pilot && ./ops/backup-source' |
  python3 ops/backup.py receive /srv/lighthouse-backups/recovery --budget-bytes 8589934592 --stream pilot
```

Inspect `lighthouse-YYYY-MM-DD.tar` and its modification time for the latest successful run. Restore into a new path. Existing destinations are refused. On Linux, perform the isolated restore as its administrator so the Core files can be assigned to the image's UID 1500. Recover credentials separately. On full-host replacement point Core and the workers at the recovered directories and reuse node ID `lighthouse`. Verify the database, definitions and [restored staging cursor and permissions](ops/README.md#verify-the-restored-staging-cursor) before admitting producers.

```sh
python3 ops/backup.py verify /path/to/lighthouse-YYYY-MM-DD.tar
python3 ops/backup.py restore /path/to/lighthouse-YYYY-MM-DD.tar /path/to/new-recovery
python3 -m ops.restore_check
```

## Continuous integration

[Lighthouse CI](.github/workflows/ci.yml) runs on pull requests to any branch,
merge queues and pushes to `main`. The unit tests, Compose pilot and storage
checks run independently on fresh Linux runners. The pilot checks authenticated
intake, duplicate delivery and read-only MCP queries. Storage tests boot a
restored Core instance, check expiry and exercise disk pressure.

The nightly run at 05:23 UTC also waits for timeline data to expire, verifies
archived counts and runs the [recording outage](pilot/misty_outage.py) and
[login](gateway/README.md) simulations against their pinned public Misty
revisions. Select **Actions → Lighthouse CI → Run workflow** to run the full
suite on demand.

The jobs use synthetic traffic and disposable credentials. For local runs,
use a fresh checkout and a separate Compose project. The workflow tears down
its project volumes even when a check fails.

## Verification commands

| Command | Evidence |
| --- | --- |
| `python3 pilot/verify.py` | Real ingest, deduplication and upstream MCP timeline queries |
| `python3 scripts/check_intake.py` | Producer isolation, field projection, conflict handling, late events and delivery |
| `python3 scripts/check_core_expiry.py` | Query-time expiry and measured physical cleanup in a capped Core instance |
| `python3 scripts/check_pressure.py` | Storage hysteresis, physical SQLite reclamation and delivery recovery on capped filesystems |
| `python3 -m unittest intake.test_recovery` | [Ledger upgrade](ops/README.md#ledger-capacity-and-upgrades), expiry and recovery with an undelivered timeline |
| From Misty, run `.venv/bin/python scripts/telemetry/verify_lighthouse.py --lighthouse ../Lighthouse` | Replay Misty's SDK receipts in [the ingestion fixture](pilot/misty_ingest.py), reject a missing voice-loss receipt and recover the original hour. Add `--collector /path/to/misty/otelcol-contrib --native /path/to/lighthouse/otelcol-contrib /path/to/influxdb3` for [the disposable native check](pilot/misty_native.py). |
| `python3 pilot/misty_outage.py` | Misty's recording handlers save a fixture and post a link during a simulated telemetry outage. Requires a sibling Misty checkout and its test dependencies |
| `python3 -m unittest discover -s intake` | Recording markers, source-time retention, identity, acknowledgements and retry after restart |
| `python3 -m unittest rollups.test_rollups rollups.test_responses rollups.test_archive_recovery ops.test_backup scripts.test_bootstrap` | Late arrivals, acknowledgements, archive recovery, backup rotation and token separation |
| `python3 -m rollups.retention_check` | Disposable real Core retention boundary and archived counts |
| `python3 -m ops.restore_check` | Three backup cycles and a restored Core query after hourly expiry |

Real email delivery, producer HTTPS reachability from Railway, the permanent off-site location, and compute-team workload measurements are deployment checks. Local rehearsal results are recorded in the [pilot report](pilot/RESULTS.md).
