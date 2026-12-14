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
