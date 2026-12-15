import { createConnection } from "node:net";
import { memoFeed } from "./mbta-feed";
import { trackerPool } from "./tracker-db";
import { observeCluster } from "./cluster-history";
import { sparkEndpoints, sparkUIOrigin, tcpAddress, topologyEndpoints } from "./topology-endpoints";
import type { ClusterNode, ComponentHealth, ComponentStatus, TopologyEvent, TopologySnapshot } from "./topology";

const TIMEOUT = 2700;
const fresh = (timestamp: Date | undefined | null, seconds: number) =>
  timestamp != null && Date.now() - timestamp.getTime() < seconds * 1000;
const known = (status: ComponentStatus, detail: string): ComponentHealth => ({ status, detail });

function connectionRefused(error: unknown) {
  const item = error as {code?: string; cause?: {code?: string}};
  return item?.code === "ECONNREFUSED" || item?.cause?.code === "ECONNREFUSED";
}

async function httpProbe(base: string | undefined, path: string, label: string, verify?: (res: Response) => Promise<boolean>) {
  if (!base) return known("Unknown", label + " health probe is unconfigured.");
  try {
    const url = new URL(path, base);
    if (!["http:", "https:"].includes(url.protocol) || url.username || url.password) {
      return known("Unknown", label + " health endpoint has an invalid URL.");
    }
    const res = await fetch(url, { signal: AbortSignal.timeout(TIMEOUT), cache: "no-store", redirect: "error" });
    if (res.ok) return !verify || await verify(res)
      ? known("Online", label + " health endpoint responded.")
      : known("Offline", label + " reported an unhealthy dependency.");
    if (res.status >= 500) return known("Offline", label + " health endpoint reported HTTP " + res.status + ".");
    return known("Unknown", label + " health endpoint returned HTTP " + res.status + ".");
  } catch (error) {
    if (connectionRefused(error)) return known("Offline", label + " endpoint refused the connection from this server.");
    if (error instanceof TypeError || (error instanceof Error && error.name === "TimeoutError")) {
      return { ...known("Unknown", label + " endpoint could not be reached from the tracker."), unreachable: true };
    }
    return known("Unknown", label + " health check could not be completed.");
  }
}

function kafkaProbe(address: string | undefined): Promise<ComponentHealth> {
  const target = tcpAddress(address);
  if (!target) return Promise.resolve(known("Unknown", "Kafka listener probe is unconfigured."));
  return new Promise((resolve) => {
    const clientId = Buffer.from("il14-topology");
    const frame = Buffer.alloc(14 + clientId.length);
    frame.writeInt32BE(frame.length - 4, 0);
    frame.writeInt16BE(18, 4); // ApiVersions v0, request header v1.
    frame.writeInt32BE(1, 8);  // correlation id
    frame.writeInt16BE(clientId.length, 12);
    clientId.copy(frame, 14);

    let response = Buffer.alloc(0);
    const socket = createConnection(target);
    const finish = (status: ComponentStatus, detail: string) => { clearTimeout(timer); socket.destroy(); resolve(known(status, detail)); };
    const timer = setTimeout(() => finish("Unknown", "Kafka ApiVersions request timed out."), TIMEOUT);
    socket.once("connect", () => socket.write(frame));
    socket.on("data", (buffer) => {
      response = Buffer.concat([response, buffer]);
      if (response.length < 10) return;
      const size = response.readInt32BE(0);
      if (size < 10 || size > 65_536 || response.readInt32BE(4) !== 1 || response.readInt16BE(8) !== 0) {
        finish("Unknown", "Kafka listener did not return a valid ApiVersions response.");
        return;
      }
      if (response.length >= size + 4) finish("Online", "Kafka broker answered a read-only ApiVersions request.");
    });
    socket.once("error", (error) => finish(connectionRefused(error) ? "Offline" : "Unknown",
      connectionRefused(error) ? "Kafka listener refused the connection from this server." : "Kafka listener is unreachable from this server."));
    socket.once("end", () => finish("Unknown", "Kafka listener closed without completing the check."));
  });
}

function zooKeeperHealth(target: { host: string; port: number }): Promise<ComponentHealth> {
  return new Promise((resolve) => {
    const socket = createConnection(target);
    let response = "";
    const finish = (health: ComponentHealth) => {
      clearTimeout(timer);
      socket.destroy();
      resolve(health);
    };
    const timer = setTimeout(() => finish({
      ...known("Unknown", "ZooKeeper status probe timed out from the tracker."), unreachable: true,
    }), TIMEOUT);
    socket.setEncoding("utf8");
    socket.once("connect", () => socket.write("srvr"));
    socket.on("data", (chunk: string) => {
      response += chunk;
      const mode = response.match(/^Mode:\s*(standalone|leader|follower|observer|read-only)\r?$/im)?.[1];
      if (mode) finish(known("Online", "ZooKeeper reported " + mode + " mode."));
      else if (response.length > 8192) finish(known("Unknown", "Unexpected ZooKeeper status response."));
    });
    socket.once("end", () => finish(/not currently serving requests/i.test(response)
      ? known("Offline", "ZooKeeper reported that it cannot serve requests.")
      : known("Unknown", "ZooKeeper did not return a serving mode from its srvr command.")));
    socket.once("error", (error) => finish(connectionRefused(error)
      ? known("Offline", "ZooKeeper refused the connection from the tracker.")
      : { ...known("Unknown", "ZooKeeper could not be reached from the tracker."), unreachable: true }));
  });
}

async function zooKeeperNode(value: string | undefined): Promise<ClusterNode | null> {
  const target = tcpAddress(value);
  if (!target) return null;
  const address = target.host + ":" + target.port;
  return {
    id: "zookeeper-" + address, name: "ZooKeeper", role: "ZooKeeper", address, uiAddress: null,
    registeredMaster: null, registeredMasterId: null, resources: null, applicationIds: [],
    ...await zooKeeperHealth(target),
  };
}

type SparkResources = { cores?: number; coresused?: number; memory?: number; memoryused?: number };
type SparkWorker = SparkResources & { id: string; host: string; port: number; state: string; webuiaddress?: string };
type SparkApplication = { id: string; name: string };
type SparkMaster = { url?: string; status: string; workers: SparkWorker[]; activeapps?: SparkApplication[] };
type SparkWorkerState = SparkResources & { id: string; masterurl?: string; executors?: { appid: string }[] };
const liveApplication = "IL14 Live positions PostgreSQL";
const historyApplication = "IL14 Silver positions Hudi history";
const sparkMasterStatus: Record<string, ComponentStatus> = {
  ALIVE: "Active", STANDBY: "Standby", RECOVERING: "Recovering", COMPLETING_RECOVERY: "Recovering",
};

async function driverNode(base: string | undefined, name: string, expectedApplication: string): Promise<ClusterNode | null> {
  const uiAddress = sparkUIOrigin(base);
  if (!uiAddress) return null;
  let applicationId: string | undefined;
  const health = await httpProbe(uiAddress, "/api/v1/applications", "Spark driver", async (res) => {
    const applications: SparkApplication[] = await res.json();
    if (!Array.isArray(applications) || !applications.every((app) => typeof app?.id === "string" && typeof app.name === "string")) {
      throw new Error("Invalid Spark applications response");
    }
    applicationId = applications.find(({ name }) => name === expectedApplication)?.id;
    return true;
  });
  return {
    ...health, id: expectedApplication === historyApplication ? "driver-history" : "driver-live",
    name, role: "Driver", uiAddress,
    address: null, registeredMaster: null, registeredMasterId: null, resources: null,
    applicationIds: applicationId ? [applicationId] : [],
    detail: health.status !== "Online" ? health.detail : applicationId
      ? "The driver reports " + expectedApplication + " as " + applicationId + "."
      : "The driver API responded. " + expectedApplication + " has yet to appear.",
  };
}

function sparkAddress(value: string | undefined) {
  if (!value || !URL.canParse(value)) return null;
  const url = new URL(value);
  return url.protocol === "spark:" && url.hostname && url.port && !url.username && !url.password ? "spark://" + url.host : null;
}

function resources({ cores, coresused, memory, memoryused }: SparkResources) {
  const measured = (value?: number) => typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null;
  return { cores: measured(cores), usedCores: measured(coresused), memoryMiB: measured(memory), usedMemoryMiB: measured(memoryused) };
}

async function standaloneCluster(): Promise<Pick<TopologySnapshot, "cluster" | "applicationId" | "applicationIds">> {
  const masterEndpoints = sparkEndpoints(process.env.TRACKER_TOPOLOGY_SPARK_MASTERS, "Master");
  const workerEndpoints = sparkEndpoints(process.env.TRACKER_TOPOLOGY_SPARK_WORKERS, "Worker");
  if (!masterEndpoints.length && !workerEndpoints.length) return { cluster: null, applicationId: null, applicationIds: { live: null, history: null } };
  const [masters, directWorkers] = await Promise.all([
    Promise.all(masterEndpoints.map(async ({ id, name, base, uiAddress }) => {
      let payload: SparkMaster | undefined;
      const health = await httpProbe(base, "/json/", name + " Master", async (res) => {
        const body = await res.json() as SparkMaster;
        if (typeof body.status !== "string" || !Array.isArray(body.workers)) throw new Error("Invalid Spark state");
        payload = body;
        return true;
      });
      const node: ClusterNode = {
        id, role: "Master", name, uiAddress, address: sparkAddress(payload?.url), registeredMaster: null,
        registeredMasterId: null, resources: null, applicationIds: [],
        ...(payload ? known(sparkMasterStatus[payload.status] ?? "Unknown", "Spark reports " + payload.status + ".") : health),
      };
      return { node, payload };
    })),
    Promise.all(workerEndpoints.map(async ({ id, name, base, uiAddress }) => {
      let payload: SparkWorkerState | undefined;
      const health = await httpProbe(base, "/json/", name + " Worker", async (res) => {
        const body = await res.json() as SparkWorkerState;
        if (typeof body.id !== "string") throw new Error("Invalid Spark Worker state");
        payload = body;
        return true;
      });
      const node: ClusterNode = {
        id, name, role: "Worker", uiAddress, address: null, registeredMaster: sparkAddress(payload?.masterurl),
        registeredMasterId: null, resources: payload ? resources(payload) : null,
        applicationIds: Array.isArray(payload?.executors) ? [...new Set(payload.executors.map((item) => item.appid))] : [],
        ...health,
      };
      return { node, workerId: payload?.id, host: uiAddress ? new URL(uiAddress).hostname : "" };
    })),
  ]);
  const activeMasters = masters.filter(({ node }) => node.status === "Active");
  const activeMaster = activeMasters.length === 1 ? activeMasters[0] : undefined;
  const activeWorkers = activeMaster?.payload?.workers ?? [];
  const reportedHealth = (worker: SparkWorker) => {
    if (worker.state === "ALIVE") return known("Online", `Registered with ${activeMaster?.node.name} Master.`);
    return known(worker.state === "DEAD" || worker.state === "DECOMMISSIONED" ? "Offline" : "Unknown",
      "Active Master reports " + worker.state + ".");
  };
  const registration = (worker: SparkWorker) => worker.state === "ALIVE" && activeMaster
    ? { registeredMaster: activeMaster.node.address ?? activeMaster.node.name, registeredMasterId: activeMaster.node.id }
    : { registeredMaster: null, registeredMasterId: null };
  const matchedWorkers = new Set<string>();
  const workers = directWorkers.map(({ node, workerId, host }) => {
    const candidates = activeWorkers.filter((worker) => worker.host === host || worker.id === workerId);
    for (const worker of candidates) matchedWorkers.add(worker.id);
    if (node.status === "Offline") return node;
    // A restarted daemon gets a new Spark worker ID. Ignore its old registration once the UI returns the new ID.
    const current = workerId ? candidates.find((worker) => worker.id === workerId) :
      candidates.find((worker) => worker.state === "ALIVE") ?? candidates.at(-1);
    if (current) return { ...node, ...reportedHealth(current), ...registration(current), unreachable: false,
      address: sparkAddress(`spark://${current.host}:${current.port}`), resources: current.state === "ALIVE" ? resources(current) : null };
    return node;
  });
  const discovered = activeWorkers.filter((worker) => !matchedWorkers.has(worker.id)).map((worker): ClusterNode =>
    ({ id: "worker-" + worker.id, name: worker.host || worker.id, role: "Worker", uiAddress: sparkUIOrigin(worker.webuiaddress),
      address: sparkAddress(`spark://${worker.host}:${worker.port}`), resources: worker.state === "ALIVE" ? resources(worker) : null,
      applicationIds: [], ...registration(worker), ...reportedHealth(worker) }));
  const applications = activeMaster?.payload?.activeapps ?? [];
  const liveId = applications.find(({ name }) => name === liveApplication)?.id ?? null;
  const historyId = applications.find(({ name }) => name === historyApplication)?.id ?? null;
  return { cluster: [...masters.map(({ node }) => node), ...workers, ...discovered],
    applicationId: liveId, applicationIds: { live: liveId, history: historyId } };
}

type QueryRow = { query: string; lastBatch: Date };
type EventRow = { id: string; query: string; kind: string; at: Date };
const ignoreMissing = (error: unknown) => {
  if ((error as {code?: string}).code === "42P01") return { rows: [] };
  throw error;
};

async function databaseEvidence(database: string | undefined) {
  const writes: TopologySnapshot["writes"] = { postgres: null, hudi: null };
  const components: Record<string, ComponentHealth> = {
    postgres: known("Unknown", "Serving database connection is unconfigured."),
    producer: known("Unknown", "No recent accepted position can verify producer activity."),
    "stop-producer": known("Unknown", "No direct health signal for the stop-times producer."),
    live: known("Unknown", "No recent live-query telemetry."),
    history: known("Unknown", "No recent Hudi history-query telemetry."),
    forecast: known("Unknown", "No direct health signal for the streaming MBTA stop-times query."),
    silver: known("Unknown", "No recent vehicle Silver commit has been observed."),
    gold: known("Unknown", "No direct Hudi Gold health probe."),
    refresh: known("Unknown", "No direct health signal for the reporting refresh."),
    bronze: known("Unknown", "Bronze runs separately and has no health probe configured."),
  };
  const events: TopologyEvent[] = [];
  if (!database) return { components, events, writes };
  const db = trackerPool(database);
  try {
    await db.query("SELECT 1");
    components.postgres = known("Online", "PostgreSQL answered a read-only query.");
  } catch (error) {
    components.postgres = connectionRefused(error)
      ? known("Offline", "The configured PostgreSQL endpoint refused the connection.")
      : known("Unknown", "The PostgreSQL health check failed.");
    return { components, events, writes };
  }
  const signals = await Promise.allSettled([
    db.query<{ latest: Date }>("SELECT max(ingested_at) AS latest FROM il14_latest_vehicle_positions"),
    db.query<QueryRow>(`SELECT query_name AS query, max(completed_at) AS "lastBatch"
      FROM il14_pipeline_batches WHERE completed_at >= now() - interval '5 minutes' GROUP BY query_name`).catch(ignoreMissing),
    db.query<EventRow>(`SELECT id::text, query_name AS query, kind, observed_at AS at FROM il14_pipeline_events
      WHERE observed_at >= now() - interval '24 hours'
        AND kind IN ('started', 'idle', 'stopped', 'stream_failed', 'hudi_commit', 'hudi_write_failed', 'postgres_publish_failed', 'postgres_published')
      ORDER BY observed_at DESC, id DESC LIMIT 1500`).catch(ignoreMissing),
    db.query<{ latest: Date }>("SELECT max(computed_at) AS latest FROM il14_route_hourly WHERE dataset_id = 'live'").catch(ignoreMissing),
  ]);
  const [positionRows, batches, lifecycle, gold] = signals.map((result) => result.status === "fulfilled" ? result.value.rows : []);
  if (fresh((positionRows[0] as {latest?: Date})?.latest, 45)) components.producer = known("Active", "A recently ingested vehicle event has reached the serving database.");
  if (fresh((gold[0] as {latest?: Date})?.latest, 90 * 60)) components.gold = known("Active", "Gold route metrics computed in the last 90 minutes reached PostgreSQL.");
  const eventRows = lifecycle as EventRow[];
  writes.postgres = eventRows.find((event) => event.kind === "postgres_published")?.at.toISOString() ?? null;
  writes.hudi = eventRows.find((event) => event.kind === "hudi_commit")?.at.toISOString() ?? null;
  for (const [query, id] of [["il14_positions_postgres", "live"], ["il14_positions", "history"]]) {
    const state = eventRows.find((item) => item.query === query && ["started", "idle", "stopped", "stream_failed"].includes(item.kind));
    const batch = (batches as QueryRow[]).find((item) => item.query === query)?.lastBatch;
    if (state?.kind === "stream_failed" || state?.kind === "stopped") {
      components[id] = known("Offline", state.kind === "stream_failed" ? "Spark reported that the query failed." : "Spark reported that the query stopped.");
    } else if (fresh(batch, 60) && (!state || batch! >= state.at)) {
      components[id] = known("Active", "Spark recently completed a micro-batch.");
    } else if (state?.kind === "idle" && fresh(state.at, 60)) {
      components[id] = known("Online", "Spark reported an idle query waiting for input.");
    } else if (state?.kind === "started" && fresh(state.at, 60)) {
      const failedBefore = eventRows.find((item) => item.query === query && item.kind === "stream_failed" && item.at < state.at);
      components[id] = failedBefore
        ? known("Recovering", "Spark restarted after a reported failure. A completed batch is pending.")
        : known("Online", "Spark reported a query start. A completed batch is pending.");
    }
  }
  const silver = eventRows.find((event) => event.kind === "hudi_commit" || event.kind === "hudi_write_failed");
  if (silver?.kind === "hudi_write_failed") components.silver = known("Offline", "The latest observed vehicle Silver write failed.");
  if (silver?.kind === "hudi_commit" && fresh(silver.at, 120)) components.silver = known("Active", "A vehicle Silver commit completed recently.");
  const failures = new Map<string, EventRow>();
  for (const event of [...eventRows].reverse()) {
    const sink = event.kind.startsWith("hudi_") ? "silver" : event.kind.startsWith("postgres_") ? "postgres" : null;
    const component = sink ?? (event.query === "il14_positions" ? "history" : "live");
    const message = { stream_failed: "Spark query failed", hudi_write_failed: "Hudi Silver write failed",
      postgres_publish_failed: "PostgreSQL publication failed", stopped: "Spark query stopped" }[event.kind];
    if (message) {
      if (event.kind !== "stopped") failures.set(component, event);
      events.push({ id: "exporter-" + event.id, component, message, at: event.at.toISOString(),
        severity: event.kind === "stopped" ? "info" : "failure" });
    }
    const recovered = { hudi_commit: "Hudi Silver write resumed", postgres_published: "PostgreSQL publication resumed",
      started: "Spark query restarted after failure" }[event.kind];
    if (recovered && failures.delete(component)) {
      events.push({ id: "exporter-" + event.id, component, message: recovered, at: event.at.toISOString(), severity: "recovery" });
    }
  }
  return { components, events: events.reverse().slice(0, 12), writes };
}

export const topologySnapshot = memoFeed<TopologySnapshot>(4000, async () => {
  const [database, mbta, kafka, kafkaUI, minio, grafana, airflow, spark, coordinator, liveDriver, historyDriver] = await Promise.all([
    databaseEvidence(process.env.TRACKER_DATABASE_URL),
    httpProbe("https://api-v3.mbta.com", "/vehicles?filter%5Broute%5D=1&page%5Blimit%5D=1", "MBTA V3 vehicles",
      async (res) => {
        if (!Array.isArray((await res.json()).data)) throw new Error("Invalid MBTA vehicle feed");
        return true;
      }),
    kafkaProbe(process.env.TRACKER_TOPOLOGY_KAFKA),
    httpProbe(process.env.TRACKER_TOPOLOGY_KAFKA_UI_DIRECT || process.env.TRACKER_TOPOLOGY_KAFKA_UI,
      "/actuator/health", "Kafka UI", async (res) => {
        const body = await res.json();
        if (typeof body.status !== "string") throw new Error("Invalid Kafka UI health response");
        return body.status === "UP";
      }),
    httpProbe(process.env.TRACKER_TOPOLOGY_MINIO, "/minio/health/live", "MinIO"),
    httpProbe(process.env.TRACKER_TOPOLOGY_GRAFANA, "/api/health", "Grafana",
      async (res) => {
        const body = await res.json();
        if (typeof body.database !== "string") throw new Error("Invalid Grafana health response");
        return body.database === "ok";
      }),
    httpProbe(process.env.TRACKER_TOPOLOGY_AIRFLOW, "/api/v2/monitor/health", "Airflow",
      async (res) => {
        const body = await res.json();
        const checks = [body?.metadatabase?.status, body?.scheduler?.status, body?.dag_processor?.status];
        if (checks.some((status) => status === "unhealthy")) return false;
        if (checks.some((status) => status !== "healthy")) throw new Error("Incomplete Airflow health report");
        return true;
      }),
    standaloneCluster(),
    zooKeeperNode(process.env.TRACKER_TOPOLOGY_ZOOKEEPER),
    driverNode(process.env.TRACKER_TOPOLOGY_SPARK_DRIVER, "Live Spark Driver", liveApplication),
    driverNode(process.env.TRACKER_TOPOLOGY_SPARK_HISTORY_DRIVER, "Hudi History Spark Driver", historyApplication),
  ]);
  const cluster = spark.cluster || coordinator || liveDriver || historyDriver
    ? [coordinator, ...(spark.cluster ?? []), liveDriver, historyDriver].filter((node): node is ClusterNode => node !== null) : null;
  const checkedAt = new Date().toISOString();
  const history = await observeCluster(cluster, spark.applicationId, checkedAt);
  return {
    checkedAt, ...spark, cluster, ...history, writes: database.writes, endpoints: topologyEndpoints(cluster),
    components: { ...database.components, mbta, kafka, "kafka-ui": kafkaUI, minio, grafana, airflow,
      "historical-source": known("Unknown", "Daily MBTA LAMP vehicle events and GTFS timetables supply observed arrivals and schedules."),
      "historical-bronze": known("Unknown", "Airflow's daily job stores LAMP files and GTFS snapshots in MinIO."),
      "batch-runtime": known("Unknown", "Airflow submits the historical Spark job that matches observed stops to GTFS. No direct job status is available."),
      "gold-jobs": known("Unknown", "Airflow can launch the hourly aggregations, observed punctuality job, and MLlib prediction job."),
      "forecast-silver": known("Unknown", "Spark stores the schedule, prediction, and matched stop-time tables in Hudi on MinIO."),
      "observed-silver": known("Unknown", "Spark matches actual arrivals from LAMP to the GTFS schedule and stores the results in Hudi."),
      tracker: known("Online", "The tracker topology API responded. Bus details can fetch arrival estimates from MBTA when the serving database has none.") },
    events: database.events,
  };
});
