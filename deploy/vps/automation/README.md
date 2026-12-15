# VPS automatic deployment

The VPS polls GitHub every two minutes. For the current `main` commit it
requires a successful push run of `ci.yml`, including the release job's image
publication step. It validates the Compose files from that exact checkout,
deploys the tested application images, then builds and updates the Airflow
batch stack from the same release.

The script manages the position producer, stop-time producer, Spark streams,
serving refresh, and Airflow batch stack. Airflow keeps its existing database
volume, private environment file, and stable auth/log directories; the latter
are mounted from `/root/il14-airflow/airflow/.auth` and `/root/il14-airflow/airflow/logs`
by default so rotating the release checkout does not hide Airflow credentials.
Its Spark runtime is rebuilt from the release source so batch jobs use the
distributed HA cluster settings. The
deployment does not unpause or trigger DAGs. PostgreSQL, Grafana, Kafka, and
MinIO remain in their existing Compose projects.

The app rollout is verified by checking its image tags and a fresh GPS
timestamp in PostgreSQL. If Airflow deployment fails after that, the app stays
on the verified release and the next deployment check retries the Airflow
update. Airflow rollout is postponed while a task is running.

## Install on the VPS

From this directory on the VPS, run as root:

```bash
install -D -m 0755 deploy.py /usr/local/lib/il14-autodeploy/deploy.py
install -D -m 0755 il14-deploy /usr/local/bin/il14-deploy
install -D -m 0644 il14-autodeploy.service /etc/systemd/system/il14-autodeploy.service
install -D -m 0644 il14-autodeploy.timer /etc/systemd/system/il14-autodeploy.timer
systemctl daemon-reload
```

For the existing installation, after the new commit has been fetched to its
release directory, update the installed deployment program once:

```bash
sha=$(git ls-remote https://github.com/ibnahmadhassan-2/BigData_project_IL14.git refs/heads/main | cut -f1)
release="/var/lib/il14-autodeploy/releases/$sha"
test -f "$release/deploy/vps/automation/deploy.py"
install -D -m 0755 "$release/deploy/vps/automation/deploy.py" /usr/local/lib/il14-autodeploy/deploy.py
```

Then run `il14-deploy`. If the latest release has not been fetched yet, wait for
the timer or run the current `il14-deploy` once, then repeat the install
command above. The timer and the manual command use the same installed
deployment program. This copy is a one-time upgrade of the installed runner;
future source changes to `deploy.py` require installing that updated file too.

Record the existing app release once during initial setup. Use its actual Git
checkout, not the `/root/il14-app` directory that holds the deployment
environment file:

```bash
python3 /usr/local/lib/il14-autodeploy/deploy.py --adopt /root/il14-release-c316ed1
python3 /usr/local/lib/il14-autodeploy/deploy.py --dry-run
systemctl enable --now il14-autodeploy.timer
systemctl list-timers il14-autodeploy.timer
```

Defaults point at `ibnahmadhassan-2/BigData_project_IL14`, store deploy state
and release checkouts in `/var/lib/il14-autodeploy`, and read the app env from
`/root/il14-app/.env.vps`. Airflow reads its private env from
`/root/il14-airflow-private/vps.env`. Override with `IL14_GITHUB_REPO`,
`IL14_DEPLOY_STATE_DIR`, `IL14_VPS_ENV_FILE`, or
`IL14_AIRFLOW_ENV_FILE`, `IL14_AIRFLOW_AUTH_DIR`, or
`IL14_AIRFLOW_LOG_DIR` in `/etc/il14-autodeploy.env`. For private
repositories, configure read-only Git and GHCR access on the VPS and set an
Actions-read `IL14_GITHUB_READ_TOKEN` in that file. Keep it root-readable
only.

## Observe or pause

```bash
il14-deploy
systemctl disable --now il14-autodeploy.timer
```

The final command pauses future checks and leaves current containers running.
If the app rollout fails, the script restores the previous app release and
verifies fresh PostgreSQL data before marking the failed SHA. Airflow updates
are retried on the next check until successful.
