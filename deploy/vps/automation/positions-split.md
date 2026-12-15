# Isolate live position serving from Hudi writes

The opt-in position overlay runs two applications. The existing
`spark-positions` container retains its name, live checkpoint, PostgreSQL
destination and Spark UI. It uses one executor core on the Standalone
cluster. Either existing worker can host that executor after a worker loss.

The `spark-positions-history` container runs a single-core local Spark
application on the VPS. It resumes the existing Hudi history checkpoint and
writes the same Silver table. It reports progress and commits to the same
monitoring tables. Its driver is independent of the Standalone workers.

Install the updated VPS deployment runner and enable `IL14_POSITIONS_SPLIT=true`
in the systemd service environment. The deployer replaces the combined driver
before starting the separate Hudi writer. It requires both a fresh PostgreSQL
position and a fresh Hudi commit before accepting the split deployment. On
failure it stops the separate writer before restarting the previous combined
release. Both checkpoints and all three configured routes carry forward.

To switch back, set `IL14_POSITIONS_SPLIT=false` in the same systemd environment
file and run `il14-deploy`. The same verified release can switch modes safely.
