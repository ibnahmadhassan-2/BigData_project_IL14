# Run the live Spark position applications on the cluster

The VPS runs separate live PostgreSQL and Hudi history Spark applications on
the existing HA Standalone cluster. The VPS Worker has one core, the original
Azure Worker has one core, and the added Azure Worker has two cores: four
worker cores total. Each application can use up to two cores.

The applications keep the existing Kafka topic, live and Hudi checkpoints,
Hudi tables and PostgreSQL serving connection. Spark chooses from available
Worker slots; it cannot pin live processing to the VPS plus the new Azure VM
and Hudi to named Azure hosts. The MBTA prediction stream and batch jobs keep
their current execution settings.

## Register the Workers first

Use three x86-64 Linux hosts with Docker Compose and Tailscale access to each
other: the VPS and both Azure VMs. The published image targets Linux AMD64.
Copy this directory to all three hosts. On each machine save a private env file:

```sh
cp cluster.env.example cluster.env
chmod 600 cluster.env
sed -i "s/^IL14_SPARK_NODE_IP=.*/IL14_SPARK_NODE_IP=$(tailscale ip -4)/" cluster.env
```

Set `IL14_SPARK_MASTER_IP` to the VPS Tailscale IPv4. Set the
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` used by the Spark services on
all three Workers. Use the Spark application's scoped MinIO credentials. Keep
`IL14_SPARK_WORKER_CORES=1` and `IL14_SPARK_WORKER_MEMORY=1g` on the VPS and
original Azure VM; set them to `2` and `3g` on the added Azure VM. Executors
use these credentials to read and write the existing Hudi tables.

On the VPS:

```sh
docker compose --env-file cluster.env up -d master worker
```

On Azure:

```sh
docker compose --env-file cluster.env up -d worker
```

Open `http://100.77.236.48:18080/` and verify that all three Workers are
**Alive**, with four total cores. Use the same Spark image release on all
Workers. Set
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

Apply the release with `il14-deploy`. With `IL14_POSITIONS_SPLIT=true`, its
release runner switches the live publisher and Hudi writer in a checkpoint-
safe order and verifies both PostgreSQL and Hudi writes. Keep the two-Master
URL and driver settings in `/root/il14-app/.env.vps`; they apply to both apps.

The Master RPC port is 17077, and Worker RPC uses 17078. The executors must
reach the live driver on ports 17079/17080 and the history driver on
17089/17090. Executor BlockManagers use dynamic ports, allowing multiple
executors on the same Worker. Master, Worker, live driver, Airflow batch
driver and Hudi history UIs use ports 18080, 18081, 18082, 18083 and 18084.
Workers and Masters bind to Tailscale addresses; both streaming drivers publish
their RPC and UI ports on the VPS Tailscale IP.

## Demonstrate Worker loss

In the live and Hudi driver UIs at `http://100.77.236.48:18082/` and
`http://100.77.236.48:18084/`, use **Executors** to confirm tasks ran on
multiple Worker hosts. While the VPS executor has an active task,
stop the VPS Worker from this directory:

```sh
docker compose --env-file cluster.env stop worker
```

The live application should keep publishing to PostgreSQL and the Hudi
application should keep committing using the surviving Azure Workers. Check
each application's ID and note any gap between successful writes. Start the VPS Worker again
with `docker compose --env-file cluster.env up -d worker`.

For the website's Topology tab, set the server-only variable
`TRACKER_TOPOLOGY_SPARK_MASTERS=VPS=http://100.77.236.48:18080/`.

The website's Topology environment should include both driver UI origins:
`TRACKER_TOPOLOGY_SPARK_DRIVER=http://100.77.236.48:18082/` and
`TRACKER_TOPOLOGY_SPARK_HISTORY_DRIVER=http://100.77.236.48:18084/`. The
checkpoints remain in the same MinIO bucket through restarts and failover.
