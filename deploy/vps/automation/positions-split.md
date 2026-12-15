# Isolate live position serving from Hudi writes

The opt-in position overlay runs two applications. The existing
`spark-positions` container retains its name, live checkpoint, PostgreSQL
destination and Spark UI. It uses up to two executor cores on the Standalone
cluster.

The `spark-positions-history` container is a second application on the same
HA Standalone cluster, with its own driver and up to two executor cores. It
resumes the existing Hudi history checkpoint and writes the same Silver
table. It reports progress and commits to the same monitoring tables.
Executor BlockManagers use dynamic ports so multiple executors can share a
Worker. Spark allocates available Workers and does not pin either application
to named machines.

Install the updated VPS deployment runner and enable `IL14_POSITIONS_SPLIT=true`
in the systemd service environment. The deployer replaces the combined driver
before starting the separate Hudi writer. It requires both a fresh PostgreSQL
position and a fresh Hudi commit before accepting the split deployment. On
failure it stops the separate writer before restarting the previous combined
release. Both checkpoints and all three configured routes carry forward.

To switch back, set `IL14_POSITIONS_SPLIT=false` in the same systemd environment
file and run `il14-deploy`. The same verified release can switch modes safely.
