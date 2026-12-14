# Tracker releases on the VPS

The release workflow publishes an immutable tracker image alongside the
producer and Spark images. The tracker continues to use the existing
`il14-tracker` Compose project. Its release hook reads the application's
verified active commit from the existing autodeploy state. An unsuccessful
tracker update restores its prior Compose configuration and image.

Install once after the website release finishes building. Run from this
directory on the VPS as root and use the existing tracker installation path:

```sh
tracker_dir=/root/il14-tracker-ty0nCo
install -D -m 0755 deploy.py /usr/local/lib/il14-autodeploy/tracker.py
install -d /etc/systemd/system/il14-autodeploy.service.d
cat > /etc/systemd/system/il14-autodeploy.service.d/tracker.conf <<EOF_INNER
[Service]
Environment=TRACKER_DEPLOY_DIR=$tracker_dir
ExecStartPost=-/usr/bin/python3 /usr/local/lib/il14-autodeploy/tracker.py
EOF_INNER
systemctl daemon-reload
systemctl start il14-autodeploy.service
journalctl -u il14-autodeploy.service -n 50 --no-pager
```

Keep the existing tracker's `.env`, `deploy/wseq20.env`, and `.data` in
its working directory. They contain host-specific settings and exports and
are outside Git. Only the tracker container is updated by the hook. Nginx
continues to proxy the existing loopback address.

A failed rollout is held for the same commit after rollback. Inspect the
journal and publish a corrected commit.

## Refresh the Hudi views on the VPS

Install the export timer to generate both website JSON files from the active
Hudi tables. The export uses the Spark image from the verified application
release. It runs separately from both streaming applications and writes only
to the tracker's existing `.data` directory. No data files travel through Git.

From this directory on the VPS:

```sh
install -D -m 0755 refresh-exports.sh /usr/local/lib/il14-autodeploy/refresh-tracker-exports.sh
install -m 0644 il14-web-exports.service il14-web-exports.timer /etc/systemd/system/
printf '%s\n' 'TRACKER_DEPLOY_DIR=/root/il14-tracker-ty0nCo' > /etc/il14-web-exports.env
chmod 600 /etc/il14-web-exports.env
systemctl daemon-reload
systemctl enable --now il14-web-exports.timer
systemctl start --no-block il14-web-exports.service
journalctl -u il14-web-exports.service -f
```

The default windows are three available Hudi snapshots and seven days ending
on the latest recorded Gold service date. Each file is replaced atomically
after its export succeeds. Use `TRACKER_EXPORT_ROUTE` or
`TRACKER_EXPORT_PERFORMANCE_DAYS` in the systemd environment file to scope
the scheduled reads. To use a dedicated read-only MinIO identity, set
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in the
tracker directory's private `.env.exports`. Otherwise the job uses the
existing lakehouse connection from the VPS application environment.
