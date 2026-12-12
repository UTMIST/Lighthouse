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

For the pilot’s 2 GiB primary allocation, `sudo ops/prepare-storage tt` creates a bounded local ext4 image and enables its mount. Run it from the deployment account or pass the account name as a second argument. Set `LIGHTHOUSE_ROLLUP_UID` and `LIGHTHOUSE_ROLLUP_GID` to that account’s numeric user and primary group IDs so the rollup worker can write its private state.

Create the mount’s `core`, `intake` and `rollups` directories. Keep the host-only variables in the checkout’s `.lighthouse/host.env`, readable only to its operator. Use absolute paths and shell assignment syntax.

```sh
LIGHTHOUSE_HOST_FILE=compose.host.yaml
LIGHTHOUSE_STATE_ROOT=/srv/lighthouse
LIGHTHOUSE_ROLLUP_STATE=/srv/lighthouse/rollups
```

Load this file with `set -a; . ./.lighthouse/host.env; set +a` before bootstrapping or operating Compose. Start Core and intake with `python3 scripts/bootstrap.py`. Add `-f compose.host.yaml` after the other Compose files for host operation. Select the desired rollup enrollment hour before the worker’s first start. Expose only the approved HTTPS intake route and authenticated MCP route. Configure the intake route to forward only `POST /v1/logs`. Keep health, drain, Core, writer, and Collector endpoints private.

## Daily backup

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
ExecStart=/bin/bash -o pipefail -c '/usr/bin/ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes lighthouse-tt-backup "./lighthouse-pilot/ops/backup-source" | /usr/bin/python3 ops/backup.py receive /srv/lighthouse-backups/recovery --budget-bytes 8589934592'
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

To rehearse without either host, run `python3 -m ops.restore_check`. This uses a disposable on-disk Core, writes a production-shaped daily result and an expired hourly control, rotates three recovery points, then starts Core on the restored files and queries both tiers. It verifies the definition, observed/affected counts and partial coverage. Live recovery also needs the separately escrowed secrets and access configuration.
