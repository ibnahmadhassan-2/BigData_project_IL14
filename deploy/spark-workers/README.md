# Run the live Spark position pipeline on two Workers

The VPS runs the existing `spark-positions` driver and one Spark Standalone
Master. One Worker runs on the VPS and another runs on Azure. Both are eligible
to execute tasks in the **same production application**.

The production driver keeps its existing Kafka topic, its separate live and
history checkpoints in MinIO, its Hudi tables and its PostgreSQL serving
connection. The split between the fast live query and the Hudi history query
is unchanged. The MBTA prediction stream and batch jobs keep their current
execution settings.

## Register the Workers first

Use two x86-64 Linux hosts with Docker Compose and Tailscale access to each
other. The published image targets Linux AMD64. Copy this directory to both
hosts. On each machine save a private env file:

```sh
cp cluster.env.example cluster.env
chmod 600 cluster.env
sed -i "s/^IL14_SPARK_NODE_IP=.*/IL14_SPARK_NODE_IP=$(tailscale ip -4)/" cluster.env
```

Set `IL14_SPARK_MASTER_IP` to the VPS Tailscale IPv4. Set the
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` used by the existing Spark
service on both Workers. Use the Spark application's scoped MinIO credentials.
Executors use them to read and write the existing Hudi tables.

On the VPS:

```sh
docker compose --env-file cluster.env up -d master worker
```

On Azure:

```sh
docker compose --env-file cluster.env up -d worker
```

Open `http://100.77.236.48:18080/` and verify that both Workers are **Alive**.
Use the same Spark image release on both Workers. Set
`IL14_SPARK_CLUSTER_IMAGE` to a compatible published release if the Spark
runtime, dependencies or executor-side code change.

## Switch the existing VPS driver over

Wait for a published application release that contains the Standalone driver
configuration. Add these lines to the VPS's existing
`/root/il14-app/.env.vps`, replacing the address if necessary:

```dotenv
IL14_SPARK_MASTER=spark://100.77.236.48:17077
IL14_SPARK_DRIVER_HOST=100.77.236.48
IL14_SPARK_DRIVER_BIND_ADDRESS=0.0.0.0
```

Apply the release with the existing VPS deployment tool. The ordinary Compose
configuration reads these settings on future releases as well. If the release
is already running, recreate **only** the existing `spark-positions` service
from that release using the production project name, env file and image tag:

```bash
read -r release_sha release_dir < <(python3 -c '
import json
with open("/var/lib/il14-autodeploy/state.json") as f:
    active = json.load(f)["active"]
print(active["sha"], active["path"])
')
IL14_IMAGE_PREFIX=ghcr.io/ibnahmadhassan-2/bigdata_project_il14 \
IL14_IMAGE_TAG="$release_sha" \
docker compose -p il14-app --env-file /root/il14-app/.env.vps \
  -f "$release_dir/deploy/vps/compose.yaml" up -d --no-deps --no-build \
  --force-recreate spark-positions
```

Recreating this service restarts the driver and the two production queries.
Spark resumes from their existing checkpoints. Verify fresh positions on the
website and new Hudi batch completions before attempting a fault.

The Master RPC port is 17077, and Worker RPC uses 17078. The executors
must reach driver RPC on 17079 and the driver block manager on 17080.
Executor block managers use 17081. The Master, Worker and driver UIs use
18080, 18081 and 18082 respectively. The Workers and Master bind to the
Tailscale addresses. The driver stays inside the application's Docker network
to keep its PostgreSQL connection and publishes its RPC and UI ports on the
VPS's Tailscale IP.

## Demonstrate Worker loss

In the driver UI at `http://100.77.236.48:18082/`, use **Executors** to confirm
that both hosts completed tasks. While the VPS executor has an active task,
stop the VPS Worker from this directory:

```sh
docker compose --env-file cluster.env stop worker
```

The same application should keep publishing to PostgreSQL and committing Hudi
batches using the surviving Azure executor. Check that the application ID stays
the same and note the gap between successful writes. Start the VPS Worker again
with `docker compose --env-file cluster.env up -d worker`.

For the website's Topology tab, set the server-only variable
`TRACKER_TOPOLOGY_SPARK_MASTERS=VPS=http://100.77.236.48:18080/`.

To return the positions job to local execution, remove the three Standalone
settings from `.env.vps` and recreate the same `spark-positions` service
again. The checkpoints remain in the same MinIO bucket.
