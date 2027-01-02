# Host operations

TT hosts the primary data filesystem. The optional backup receiver needs a filesystem physically on the second host. Check each filesystem with `findmnt` and `df` before choosing a budget. A remote mount backed by TT shares TT’s failure domain.

## Install on a capped filesystem

Use an administrator-provisioned, boot-persistent filesystem or an accurately reported filesystem quota. On a Linux pilot host these commands identify the mount and its capacity.

```sh
findmnt -T /srv/lighthouse -o TARGET,SOURCE,FSTYPE,OPTIONS
df -B1 /srv/lighthouse
docker info --format '{{.DockerRootDir}}'
```

A storage budget shared only by Lighthouse allows intake to read the right free-block thresholds. A directory on the multi-terabyte research filesystem reports free space for that entire filesystem. Include container logs and runtime overhead separately when the Docker data root lives outside the cap. Preserve a safe space reserve for research. Use a fresh Compose project for host installation.

For the pilot, `sudo ops/prepare-storage tt` creates a 2 GiB primary image and `sudo ops/prepare-storage nvidia` creates an 8 GiB backup image. Run each on the corresponding host from the deployment account or pass that account as a second argument. The images and mount points are fixed. Never reuse them for staging. Have the administrator provision dedicated staging storage on both hosts. On TT create private `core` (UID/GID 1500), `intake` (root) and `rollups` (deployment UID/GID) directories under the mounted root.

### Pin each installation

Give each installation its own operator checkout, Compose project, loopback ports, storage paths and credentials. Persist these settings in that checkout’s operator-only `.lighthouse/host.env`. This is an example for a **new** staging installation. Substitute free ports, the actual mount and the operator’s numeric IDs. Preserve the original project name and volumes for an existing installation.

```sh
COMPOSE_PROJECT_NAME=lighthouse-staging
LIGHTHOUSE_INTAKE_PORT=24318
LIGHTHOUSE_INFLUX_PORT=28181
LIGHTHOUSE_HOST_FILE=compose.host.yaml
LIGHTHOUSE_STATE_ROOT=/srv/lighthouse-staging
LIGHTHOUSE_ROLLUP_STATE=/srv/lighthouse-staging/rollups
LIGHTHOUSE_ROLLUP_UID=1001
LIGHTHOUSE_ROLLUP_GID=1001
```

From the checkout root, load the file **before bootstrap and every maintenance session**, including token changes, ticks, Compose and backup checks. Stop if any setting or mount is missing or belongs to another installation.

```sh
set -a
. ./.lighthouse/host.env || exit 1
set +a
findmnt --mountpoint "$LIGHTHOUSE_STATE_ROOT" || exit 1
docker compose -f compose.yaml -f compose.rollups.yaml -f "$LIGHTHOUSE_HOST_FILE" --profile staging config --services
```

Start Core and intake with `python3 scripts/bootstrap.py`. It reads exported settings, including the Core port at import. It does not load `host.env` itself. Bootstrap and producer commands pass the host overlay to Compose. Append `-f "$LIGHTHOUSE_HOST_FILE"` to manual Compose commands. Avoid project overrides. Secrets always live in this checkout’s `.lighthouse/secrets`. Keep separate private copies and backups for each installation. Do not put token values in `host.env`. Verify volume paths before first start and after restore. Existing named volumes retain their original driver options.

Expose only the approved HTTPS intake route for `POST /v1/logs` and the authenticated MCP route. Keep health, drain, Core, writer and Collector private. The optional MCP gateway binds a fixed loopback port 18080. Keep it off where another gateway already owns that port.

Bootstrap provisions independent named Core admin tokens for the writer, MCP read proxy and rollup workers. This enables separate revocation. Each credential still has full power over this dedicated Core instance. On upgrade, rerun bootstrap with the correct host settings before recreating the enrolled rollup services. Confirm that workers mount only `rollup-token`. Keep the bootstrap owner's `influx-token` and `offline-admin.json` out of those containers. If a named credential has been revoked, confirm its status and installation, remove its stale local copy from service, rerun bootstrap, recreate affected containers and refresh the private credential backup. Never substitute the root credential.

## Ledger capacity and upgrades

### Upgrade the ingestion services together

Check the [Misty destination header](../README.md#run-the-local-pilot) and each record’s `traffic` attribute before changing intake. Misty staging requires explicit `synthetic`, and Misty production requires explicit `live`. A missing or mismatched label rejects the whole batch before reservation. Preserve pilot replay on the pilot credentials. Never relabel a synthetic observation for production.

Start with a verified cold backup and the [installation settings](#pin-each-installation) for this project. Pause producers and scheduled backups. Stop the enrolled worker, intake, Collector and writer before updating the checkout. For example, on an existing staging installation run

```sh
docker compose -f compose.yaml -f compose.rollups.yaml -f "$LIGHTHOUSE_HOST_FILE" --profile staging stop rollup-staging intake collector influx-writer
```

Update both operator checkouts and the Misty senders. Perform any offline ledger work below while intake is stopped. Rerun bootstrap to check retention and provision credentials, then explicitly recreate all three ingestion services. Compose may reuse running processes when only files inside a bind mount have changed. In particular, the writer loads its Python code and Core token at startup. A producer token change recreates intake alone.

```sh
python3 scripts/bootstrap.py
docker compose -f compose.yaml -f "$LIGHTHOUSE_HOST_FILE" up -d --no-deps --force-recreate influx-writer collector intake
docker compose -f compose.yaml -f compose.rollups.yaml -f "$LIGHTHOUSE_HOST_FILE" --profile staging up -d --no-deps --force-recreate rollup-staging
```

Check each command before continuing. Substitute the enrolled worker and profile for other installations. For a local pilot omit the host overlay and profile, and use `rollup-pilot`. Keep the existing worker state and enrollment. Check storage pressure and the worker cursor, then confirm delivery to **both** tiers and stable first acceptance on replay. Run `python3 scripts/check_intake.py` on the pilot or use the scoped synthetic relay on staging. Inspect failures and pending work before resuming producers and backups. Intake health alone cannot verify the writer.

### Preserve the intake ledger

Stop the old intake before launching the new version against its ledger. Startup adds any missing `timeline_required` and `timeline_digest` columns. New reservations remember their original tier selection even after delivery or expiry removes the payloads. For older rows, a queued timeline, an event in the initial shared timeline policy or an acceptance time already beyond the raw window establishes timeline eligibility. After 48 hours an ambiguous replay fails the batch with HTTP 422. Preserve the original acceptance and investigate the stored evidence before deciding whether a timeline exists.

**Before rolling back** to an intake without compact checksums, stop intake, verify a fresh backup and use the offline steps below with `sudo python3 ops/upgrade_ledger.py --legacy-columns "$LIGHTHOUSE_STATE_ROOT/intake/intake.sqlite3"` as the middle command. Use the new maintenance script and SQLite 3.35 or later. Then start the older intake. This restores the original seven columns under an exclusive transaction, preserves all original observations, queues and pressure state, and checks database integrity. The intermediate eight-column intake can add its tier flag again. A later upgrade treats those rows as legacy observations. Never start both versions against one ledger.

Size the cap for the measured **aggregate** arrival rate, seven days of identities and digests, index overhead, delayed payloads, the WAL and concurrent Core growth. A missed timeline delivery can keep its digest and cutoff for 14 days after acceptance. The default per-producer burst limit of 6,000 records per minute sustained for seven days would exceed 3.8 GB for the two 32-byte hashes alone. It is unsafe to assume that rate fits the 2 GiB pilot. Include cleanup and catch-up writes in the spare space. Measure allocated bytes with `du -B1 "$LIGHTHOUSE_STATE_ROOT/intake"` at baseline, during representative replay, after an outage and after expiry. Reduce `LIGHTHOUSE_RECORDS_PER_MINUTE` or expand storage before enrolling a producer if combined projected use reaches 70%.

New ledgers use SQLite incremental vacuum. Cleanup removes expired payloads and identities in small transactions and returns free pages to the filesystem in batches. Logical tier cutoffs still apply immediately. Reclamation can take many passes. A paused installation may need a larger cap if unexpired data, Core or other files keep usage above 70%. Never delete or truncate the ledger or WAL to force a restart. Run `python3 scripts/check_pressure.py` on a disposable Docker host to rehearse a pause and recovery from actual ledger expiry.

An existing ledger with automatic vacuum disabled keeps working and warns at startup. Schedule this one-time upgrade before relying on automatic pressure recovery. First verify a cold backup, load the installation settings and stop producer traffic. Keep other maintenance and backups outside this window. Allow at least twice the ledger size plus 16 MiB of free scratch space and preserve the installation reserve. With the host bind layout, run from the checkout root:

```sh
docker compose -f compose.yaml -f "$LIGHTHOUSE_HOST_FILE" stop intake
sudo python3 ops/upgrade_ledger.py "$LIGHTHOUSE_STATE_ROOT/intake/intake.sqlite3"
docker compose -f compose.yaml -f "$LIGHTHOUSE_HOST_FILE" start intake
```

Check each command before continuing. The upgrader requires exclusive access, checks integrity and free space before rebuilding, and verifies the result. A failed preflight leaves the old mode intact. If space is short, increase the cap first. Investigate any integrity error and restore from a verified snapshot before resuming. For local named volumes, stop intake, then use `docker compose run --rm --no-deps -v "$PWD/ops:/ops:ro" intake python -B /ops/upgrade_ledger.py /var/lib/lighthouse/intake.sqlite3` for the middle step and start intake in the same project. Check the pressure status, logs, pending work and a synthetic replay before restoring traffic.

## Daily backup

Arrange a quiet window with the staging operator. A cold backup stops
intake and can exceed the Misty Collector's retry budget. Pause synthetic
traffic, drain delivery queues and check a new receipt after restart.
The ledger can only retry records that reached intake before it stopped.

Use a separate staging SSH target and forced command pointing at the staging checkout, a distinct service and timer with its own schedule, and a dedicated receiver directory and budget. The pilot example below requires those substitutions. Recovery filenames use only the UTC day. Sharing the receiver would overwrite or rotate another installation’s backups.

`ops/backup-source` requires `.lighthouse/host.env` in its own checkout and checks that the primary mount exists before stopping services. Verify all paths and the Compose project before scheduling. The snapshot lock serializes backup sources only. Keep maintenance, manual ticks, producer add/rotate/revoke and other Compose operations out of the entire cold backup window, including restarts and catch-up runs.

**Update existing receiver jobs** to pass `--stream pilot`, `--stream staging` or `--stream production` for the enrolled installation. Complete the first worker tick before scheduling. Keep the receiver checkout’s frozen metric definition in sync with the source. The receiver compares its contents byte for byte, then checks the selected cursor's SQLite integrity, checkpoint order and UTC alignment. It checks recorded counts and row formats for receipt evidence, trace associations, hourly revisions and late event hashes. Older cursors can lack the history tables. Trace and hourly checkpoints must appear together with their evidence. A late receipt checkpoint also requires that history and its own matching table. See the [rollup guidance](../rollups/README.md) for counts that predate late event tracking. SQLite replays committed WAL frames into a separate scratch copy of the intake ledger before integrity, observation and pressure checks.

Some SQLite builds keep an empty WAL and a populated shared-memory index after a clean close. In that case the receiver checks that both index headers agree, all indexed frames reached the database and its page count matches. When a nonempty WAL has a shared-memory index, the receiver matches the last recovered commit’s salts and frame checksum against the index. Equal frame counts alone can hide a stale journal. A reused WAL can contain older frames beyond SQLite's recovered commit. The receiver rejects a current-generation frame anywhere in that tail, even without the index. It allows a partial older frame only at the intake ledger’s 1 MiB journal size limit or the original 4 MiB limit. This lets the receiver verify a cold backup before the first upgrade. Restore preserves the WAL and lets SQLite rebuild the transient `-shm` index.

The receiver checks source timestamps against the retention windows at **first acceptance**, so a long outage can still be backed up. Each pending delivery must carry the original integer acceptance timestamp, scoped event identity and permitted traffic class. Each compact record must qualify for the timeline. In particular, a raw-only workflow mark promoted for a reported gap must still carry a positive drop count. If an older installation queued live Misty staging traffic or synthetic Misty production traffic, stop and reconcile the source before migration. Do not relabel records.

Before sending either tier, intake checks the queued event identity and first acceptance against the reservation. For raw deliveries it also verifies the original SHA-256 digest over the source timestamp and normalized fields. New reservations store a separate 32-byte SHA-256 digest over the source timestamp and serialized compact payload, including its first acceptance. Intake verifies it before delivery and removes it with that payload on acknowledgment or expiry. The receiver checks this digest even after raw delivery.

An outbox mismatch blocks backup rotation. Explicit requests for the damaged batch return HTTP 503. The other tier can still deliver independently. Background retries leave damaged records pending and send verified records from the same tier, even behind a full batch of damaged entries. The retry scan position is temporary and cannot clear a pending delivery. Investigate `OutboxCorruption` in the intake retry log before retention expires. Recover the original records from a known-good snapshot. Never recompute a digest over suspect data.

A checksum without its timeline payload blocks replay, the drain barrier and rollback. The first startup builds a partial index for these mismatches. Allow time to scan an existing ledger once. Recover the matching payload before expiry. Otherwise intake records the missed delivery and keeps it in the drain barrier through the normal recovery margin.

Seven- and eight-column ledgers lack that independent checksum. Upgrade marks existing rows with an empty blob and leaves their payloads unchanged. Intake checks the scope, event identity, original time window and tier eligibility on retry. When both old deliveries are pending it compares the compact fields plus any raw-only fields to the original digest. When clearing raw data it saves a checksum for a verified compact copy or keeps an unverified pair blocked. A damaged raw copy cannot block a compact record that independently matches the original digest.

For both legacy and current rows the receiver verifies any remaining raw payload against its original digest and compares any queued timeline with the compact projection. When only a legacy compact payload remains, structural checks cannot prove every field is unchanged. A failed backup check leaves the retained recovery points in place. Investigate the source or increase the budget and retry. Never discard a WAL to make a check pass.

Budget for two retained archives, the incoming archive and verification scratch on the receiver filesystem. The cursor and intake checks run sequentially. Reserve the larger of the cursor size and the ledger file size plus twice its WAL size, with additional room for filesystem overhead. Measure the cursor at peak usage. Allow roughly 100–200 bytes per retained start or outcome for rollup evidence and account for SQLite high-water marks. Compare the logged checkpoints against enrollment and recent worker output to catch stale mounts.

Run the receiver in a private checkout on NVIDIA. A dedicated SSH identity can invoke the fixed `ops/backup-source` command on TT. Restrict that identity in TT's authorized_keys to the absolute backup-source command with the OpenSSH `restrict` option. Pin the TT host key and use an NVIDIA-local SSH alias `lighthouse-tt-backup` for its address and backup identity. A scheduled run needs noninteractive access to Docker on TT and write access to the recovery directory on NVIDIA.

The following user systemd service assumes the checkout is `~/lighthouse-pilot`, the backup filesystem mounts at `/srv/lighthouse-backups`, and its approved capacity is 8 GiB. The mountpoint check prevents writing to the root filesystem when the backup disk is missing. Install the service only after the paths and budget are confirmed. Set `Persistent=true` to catch up after a missed scheduled run; a user manager needs lingering or an equivalent host service to run after logout.

```ini
# lighthouse-backup.service
[Unit]
Description=Verified Lighthouse recovery point

[Service]
Type=oneshot
WorkingDirectory=%h/lighthouse-pilot
UMask=0077
ExecStartPre=/usr/bin/mountpoint -q /srv/lighthouse-backups
TimeoutStartSec=35min
ExecStart=/bin/bash -o pipefail -c '/usr/bin/ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes -o ServerAliveInterval=15 -o ServerAliveCountMax=4 lighthouse-tt-backup "./lighthouse-pilot/ops/backup-source" | /usr/bin/python3 ops/backup.py receive /srv/lighthouse-backups/recovery --budget-bytes 8589934592 --stream pilot'
```

```ini
# lighthouse-backup.timer
[Unit]
Description=Daily Lighthouse backup

[Timer]
OnCalendar=*-*-* 04:30:00 UTC
Persistent=true
Unit=lighthouse-backup.service

[Install]
WantedBy=timers.target
```

After a manual successful run, inspect the verified file count and bytes in the service journal and the newest archive’s modification time. Enable the timer with `systemctl --user enable --now lighthouse-backup.timer`. Schedule the cold-backup window to avoid planned research and producer bursts. The snapshot includes sensitive operational records; keep its directory private.

The source allows 75 seconds for each Compose stop or restart and ten minutes for streaming. The producer of the tar file has a separate 570-second alarm. A transfer timeout invokes the local restart loop, which attempts every previously stopped service even if another restart times out. Measure a full transfer under load before scheduling. Monitor availability independently from the receiver. After a timeout, hard kill or host failure, check the actual services on TT, ensure the stream has exited, start any missing services in reverse stop order and verify replay and the worker cursor. Check the timer’s last success and the reported transfer error before retrying.

### Verify the restored staging cursor

Before resuming an enrolled staging worker, check the restored tree for `rollups/lighthouse-staging.sqlite`. Standalone `verify` and `restore` check archive contents against the manifest and still accept older snapshots without the receiver’s SQLite and definition checks. Verify the recovered metric definition against the release and open the recovered ledger alongside its WAL in an isolated, writable directory. Check its integrity, pressure state and pending deliveries. Open the restored cursor read-only and compare `first_hour` and `next_hour` with the expected enrollment and last checkpoint.

```sh
sqlite3 -readonly /path/to/new-recovery/rollups/lighthouse-staging.sqlite \
  'PRAGMA integrity_check; SELECT key, ns FROM progress ORDER BY key;'
```

Stop on missing or inconsistent state. Linux restore as root adjusts Core ownership only. Give the restored `rollups` directory and its contents to `LIGHTHOUSE_ROLLUP_UID:LIGHTHOUSE_ROLLUP_GID` and verify the worker can create its lock, update SQLite and read its own checkout’s `rollup-token`. Confirm the host overlay and rollup bind both use the recovered paths before starting services.

To rehearse without either host, run `python3 -m ops.restore_check`. This uses a disposable on-disk Core, writes a production-shaped daily result and an expired hourly control, rotates three recovery points, then starts Core on the restored files and queries both tiers. It verifies the definition, pending raw and timeline deliveries in the recovered intake ledger, observed/affected counts and partial coverage. Live recovery also needs the separately escrowed secrets and access configuration.
