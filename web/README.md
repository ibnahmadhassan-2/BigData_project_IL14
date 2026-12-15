# Boston Transit live tracker

Run `npm ci` and `npm run dev` from this directory. The default view shows live MBTA bus positions grouped on a city map. Open the route picker to search by route number or destination. Select a route for directions, route lines, stops and estimated arrivals. The fleet list supports searching for a bus, starring buses across multiple routes, and fitting the pinned group from the network view.

The browser starts a position check every three seconds when requests complete within that interval. The server shares a single MBTA position request across routes and reuses it for up to three seconds. The age shown in the fleet list comes from the GPS report itself. The route catalog and geometry come from MBTA V3. A route can appear in the catalog with zero buses currently reporting. Arrival estimates refresh every 15 seconds for the selected route and are compared with scheduled arrivals when MBTA supplies those timestamps.

## VPS deployment

The GitHub release builds the tracker image. See [tracker release deployment](../deploy/vps/tracker/README.md) to update the existing VPS Compose project from verified releases.
The same guide installs the VPS timer that generates both Hudi-backed website views from the live lakehouse.

Run this website as a separate Docker Compose project. The default configuration fetches MBTA directly so the entire bus network is available even if the IL-14 ingestion deployment only follows certain routes. Docker Compose binds the website to loopback by default. To open it from a device with Tailscale access to the VPS, bind it to the VPS's Tailscale IP:

```sh
TRACKER_BIND_IP="$(tailscale ip -4)" docker compose up -d --build
docker compose ps
```

Open the VPS's Tailscale IP on port 3014. The VPS port can be changed with `TRACKER_PORT`. The tracker does not require Kafka, MinIO, PostgreSQL, or Grafana credentials in this mode.

For development with the project's serving database, set the server-only `TRACKER_DATABASE_URL` to a read-only PostgreSQL connection string. That mode displays vehicles only for routes represented in `il14_latest_vehicle_positions`. The optional `il14_live_arrivals` relation supplies matched forecasts for the selected route.

The map uses [OpenFreeMap](https://openfreemap.org/) and [Mapcn](https://github.com/AnmolSaini16/mapcn). The vendored component and MIT license are in `components/`.

## Observed route performance

Select a route and open **Performance**. The page uses a local snapshot of
`gold/mbta_observed_route_hourly_v1` and displays the observed results for the
chosen service date. The daily on-time rate divides the total on-time count
by all matched arrivals. Median and P90 remain hourly because they cannot
be combined by averaging the hourly values.

From the repository root, in the same Spark/Hudi environment used for the
historical jobs, create or refresh the local snapshot:

```sh
spark-submit web/scripts/export-performance.py \
  --from-date 2026-11-16 --to-date 2026-11-20
```

Configure the established MinIO connection before running the export.
Hudi and the matching Hadoop S3A dependencies must be available to Spark.
The export writes `web/.data/observed-performance.json`. The website's
server-side endpoint reads the snapshot, and the browser needs no MinIO
credentials. Refreshing this snapshot is independent of the live MBTA feed.

## Hudi Time Travel

Open `/lakehouse` to inspect the active Hudi timelines for Silver vehicle
positions and Gold observed route punctuality. The tracker serves a bounded
Spark export. Browser requests read that file and never launch Spark or
contact MinIO.

Search the timeline by date, instant ID, or status and filter it to verified
snapshots when preparing a comparison. The comparison panel reports rows
before and after, net change, and per-category totals. Its expandable record
examples show the fields present on each side. The export keeps a bounded
sample for each category that has changes.

Use the existing MinIO endpoint and scoped read credentials in your Spark
environment. From the repository root, refresh the export with:

```bash
spark-submit \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.1.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  --conf spark.ui.enabled=false \
  web/scripts/export-hudi-history.py
```

The exporter reads completed timeline entries, materializes three readable
snapshots per table by default, and compares each pair by Hudi record key and
the columns displayed on the website. It also attempts one native incremental
query per table using completion-time bounds. Use `--route 1` to scope all
queries to one route, `--table positions` or `--table punctuality` for a single
table, or `--snapshots` to choose two to five snapshots per table. The same
command accepts `--local-root` for an existing local Hudi lakehouse.

The export atomically replaces `web/.data/hudi-history.json` after both
selected tables have readable data. Compose mounts this directory read-only.
On a separate tracker host, transfer the JSON to its `.data` directory, or set
`TRACKER_HUDI_HISTORY_FILE` to another mounted file. The reload button rereads
the export. The timestamp at the top shows when it was generated.

The active timeline can retain metadata after the cleaner removes the files
needed to reconstruct a snapshot. The UI distinguishes the recorded cleaner
boundary, timeline-only entries, and snapshots Spark successfully verified at
export time. Archived commits are outside this view. Native incremental
results are separate from snapshot diffs and do not represent a deletion log.

Spark reads each historical snapshot with `as.of.instant` at the requested
instant. Comparisons join the two snapshots by Hudi record key and compare
the displayed fields. The incremental export uses
`hoodie.datasource.query.type=incremental` with the start and end completion
times from the active timeline. The exporter disables the full-table fallback.
[Apache Hudi 1.1.1 query semantics](https://hudi.apache.org/docs/1.1.1/sql_queries/)

## System monitoring

Open `/system` to see route freshness from the VPS serving database. The page uses the same server-only `TRACKER_DATABASE_URL` as the live tracker.

The Spark positions service publishes batch samples when `IL14_PIPELINE_METRICS=true` (the VPS Compose default). It stores them in `public.il14_pipeline_batches` using its existing PostgreSQL writer. The dashboard's database user needs SELECT on that table. The VPS grants future tables to `grafana_reader` through its PostgreSQL initialization. Monitoring uses the last 15 minutes of samples, and the exporter prunes samples older than 48 hours.

Kafka event counts use offset advances rather than Spark's input-row counter because the position jobs can scan a batch more than once. Missing offset ranges are left blank. The live and history queries are shown separately, and only the history query reports Hudi writes and quarantined records.

The slow-batch threshold defaults to 30 seconds and can be set with
`TRACKER_SLOW_BATCH_SECONDS`. The control on the System page overrides that
value for the current view. Slow alerts use completed Spark batch durations.

The updated exporter stores lifecycle, sink failures and confirmed publication
samples in `public.il14_pipeline_events`. A publication sample includes only
rows written by the upsert and is recorded after PostgreSQL confirms the
transaction commit. Kafka LogAppendTime records supply the broker-to-PostgreSQL
metric. When Kafka supplies CreateTime instead, the page labels the result
Producer → PostgreSQL. The metric never combines those timestamp types.
[Kafka topic configuration](https://kafka.apache.org/39/configuration/topic-level-configs/)

Route diagnostics compare MBTA GPS timestamps with the serving database. Set
`TRACKER_MONITORED_ROUTES` (for example, `1,66,77`) to include routes that
have yet to report in PostgreSQL. A backend diagnosis requires explicit
evidence from the route's publisher or a measured Kafka-to-Spark delay. The
page shows an unknown stage when MBTA is ahead but the delayed stage cannot be
identified. Missing telemetry is distinct from a zero count.

### Topology health checks

Open **Endpoints** in System Monitoring or go directly to
`/system?tab=endpoints`. This tab lists the configured service addresses without
waiting for a health probe. Use it to open Grafana, MinIO, and Spark UIs or copy
broker, database, and table addresses. Spark nodes are listed from the configured
Master, Worker, and driver origins.

Open **Topology** from **System monitoring**. The graph describes the deployed
pipeline. Moving dots illustrate the configured links, and do not represent
individual Kafka messages, executors, or Spark tasks.

Use the following optional server-only settings for direct health probes.

| Setting | Expected value |
| --- | --- |
| `TRACKER_TOPOLOGY_KAFKA` | The private plaintext `host:port` listener, checked with a Kafka ApiVersions request |
| `TRACKER_TOPOLOGY_KAFKA_UI`, `TRACKER_TOPOLOGY_KAFKA_UI_DIRECT` | Public and direct Kafka UI origins. The tracker checks `/actuator/health` using the direct origin when supplied. |
| `TRACKER_TOPOLOGY_MINIO` | MinIO API origin, checked at `/minio/health/live` |
| `TRACKER_TOPOLOGY_MINIO_CONSOLE` | Browser-facing MinIO Console origin for inspector links |
| `TRACKER_TOPOLOGY_MINIO_BUCKET` | MinIO bucket shown in lakehouse paths, defaults to `il14` |
| `TRACKER_TOPOLOGY_GRAFANA` | Grafana origin, checked at `/api/health` |
| `TRACKER_TOPOLOGY_AIRFLOW` | Airflow origin, checked at `/api/v2/monitor/health` for its metadata database, scheduler, and DAG processor |
| `TRACKER_TOPOLOGY_GRAFANA_DIRECT`, `TRACKER_TOPOLOGY_AIRFLOW_DIRECT` | Optional direct addresses to display beside the corresponding browser links. These do not change health-probe destinations. |
| `TRACKER_TOPOLOGY_TRACKER`, `TRACKER_TOPOLOGY_TRACKER_DIRECT` | Optional public tracker origin and direct address for the service directory |
| `TRACKER_TOPOLOGY_SPARK_MASTERS` | Comma-separated Spark Standalone UI origins, optionally named as `VPS=http://spark-vps:8080/,Azure=http://spark-azure:8080/` |
| `TRACKER_TOPOLOGY_SPARK_WORKERS` | Comma-separated Worker UI origins. Use the same hostnames or IPs Spark reports in the Master UI. |
| `TRACKER_TOPOLOGY_SPARK_DRIVER` | Live positions driver's UI origin, checked at `/api/v1/applications` |
| `TRACKER_TOPOLOGY_SPARK_HISTORY_DRIVER` | Hudi history driver's UI origin, checked at `/api/v1/applications` |
| `TRACKER_TOPOLOGY_SPARK_BATCH_DRIVER` | Link to the batch driver UI, available while a batch job is running |
| `TRACKER_TOPOLOGY_SPARK_CONTROLS` | Browser URL for the private Spark Controls console, shown in the cluster header and endpoint directory |
| `TRACKER_TOPOLOGY_ZOOKEEPER` | Private `host:port` of the ZooKeeper client listener, checked with read-only `srvr` |

For the current VPS and Azure cluster, add this to `.env.local` for local
development or to the deployment's Compose environment file:

```dotenv
TRACKER_TOPOLOGY_SPARK_MASTERS=VPS=http://192.0.2.10:18080/,Azure=http://192.0.2.20:18080/
TRACKER_TOPOLOGY_SPARK_WORKERS=VPS=http://192.0.2.10:18081/,Azure=http://192.0.2.20:18081/
TRACKER_TOPOLOGY_SPARK_DRIVER=http://192.0.2.10:18082/
TRACKER_TOPOLOGY_SPARK_HISTORY_DRIVER=http://192.0.2.10:18084/
TRACKER_TOPOLOGY_ZOOKEEPER=192.0.2.10:2181
TRACKER_TOPOLOGY_MINIO_CONSOLE=http://192.0.2.10:9001/
```

Open **Topology** before starting the failover demo. Each configured node stays
visible during an outage. A refused connection or an active Master's explicit
Worker loss is displayed as Offline. An endpoint timeout by itself is displayed
as Unreachable. Select a node to inspect its status, address and available
allocation details. Animated links illustrate verified registrations, executor
assignments and recent writes.

The inspector links to the configured web UIs and JSON responses. TCP and
lakehouse endpoints are displayed as connection addresses. ZooKeeper uses
port 2181 and exposes the `srvr` status query through that client listener.
The Spark and ZooKeeper endpoints in the example require Tailscale access.

The tracker compares successive Topology polls and saves the most recent 60
observed cluster events and the latest leadership change. This history survives
page refreshes and tracker restarts. A transition between polls can be missed
if the cluster returns to the same state before the next sample. Keep Topology
open during the demo for continuous sampling. By default the journal is stored
in `.data/spark-cluster.json`. Docker Compose mounts the `cluster_state` volume
at `/app/cluster-state`. Set `TRACKER_CLUSTER_STATE_DIR` for a custom non-Compose
deployment.

The tracker compares the live positions application ID before and after
takeover using the elected Master's reports. The driver card checks the Spark
REST API independently and can show the application ID during an election.
PostgreSQL and Hudi timestamps come from confirmed writes recorded by
the Spark exporter and require the same read-only database connection as
System Monitoring.
