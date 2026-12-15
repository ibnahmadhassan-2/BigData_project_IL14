import { graph, type ClusterNode, type EndpointGroup, type TopologyEndpoint } from "./topology";

export function sparkUIOrigin(value: string | undefined | null) {
  if (!value || !URL.canParse(value)) return null;
  const url = new URL(value);
  return ["http:", "https:"].includes(url.protocol) && !url.username && !url.password ? url.origin : null;
}

export function sparkEndpoints(value: string | undefined, role: "Master" | "Worker") {
  return (value ?? "").split(",").map((entry) => entry.trim()).filter(Boolean).map((entry, index) => {
    const separator = entry.indexOf("=");
    const base = separator < 0 ? entry : entry.slice(separator + 1).trim();
    const name = (separator < 0 ? "" : entry.slice(0, separator).trim()) || role + " " + (index + 1);
    const uiAddress = sparkUIOrigin(base);
    return { base, name, uiAddress, id: role.toLowerCase() + "-" + (uiAddress ?? index) };
  });
}

export function tcpAddress(address: string | undefined) {
  const match = address?.match(/^([\w.-]+):(\d{1,5})$/);
  const port = Number(match?.[2]);
  return match && port >= 1 && port <= 65535 ? { host: match[1], port } : null;
}

function webEndpoint(label: string, base?: string | null, path = "/", directBase?: string): TopologyEndpoint[] {
  const origin = sparkUIOrigin(base);
  if (!origin) return [];
  const browserOrigin = configuredBrowserOrigins().get(origin) ?? origin;
  const address = new URL(path, browserOrigin).href;
  const direct = new URL(path, sparkUIOrigin(directBase) ?? origin);
  const endpoints: TopologyEndpoint[] = [{ label, address, href: address }];
  if (direct.href !== address) {
    const loopback = ["127.0.0.1", "localhost", "[::1]"].includes(direct.hostname);
    endpoints.push({ label: `${label} · ${loopback ? "VPS loopback" : "Direct"}`, address: direct.href,
      ...(loopback ? {} : { href: direct.href }) });
  }
  return endpoints;
}

let cachedOrigins: { raw: string | undefined; entries: Map<string, string> } | null = null;

function configuredBrowserOrigins() {
  const raw = process.env.TRACKER_TOPOLOGY_BROWSER_ORIGINS;
  if (cachedOrigins && cachedOrigins.raw === raw) return cachedOrigins.entries;
  const entries = new Map<string, string>();
  if (raw) {
    try {
      for (const [source, value] of Object.entries(JSON.parse(raw))) {
        const origin = sparkUIOrigin(source);
        const browser = typeof value === "string" ? sparkUIOrigin(value) : null;
        if (origin && browser && browser.startsWith("https://")) entries.set(origin, browser);
      }
    } catch {
      // Use configured service URLs when no valid browser-origin map is available.
    }
  }
  cachedOrigins = { raw, entries };
  return entries;
}

function postgresEndpoint(connection?: string): TopologyEndpoint[] {
  if (!connection || !URL.canParse(connection)) return [];
  const url = new URL(connection);
  if (!["postgres:", "postgresql:"].includes(url.protocol) || !url.hostname) return [];
  return [{ label: "Tracker SQL connection", address: `${url.hostname}:${url.port || "5432"}${url.pathname}` }];
}

type EndpointNode = Pick<ClusterNode, "id" | "name" | "role" | "address" | "uiAddress">;

export function topologyEndpoints(cluster: EndpointNode[] | null): Record<string, TopologyEndpoint[]> {
  const env = process.env;
  const driver = [
    ...webEndpoint("Spark driver UI", env.TRACKER_TOPOLOGY_SPARK_DRIVER),
    ...webEndpoint("Spark applications JSON", env.TRACKER_TOPOLOGY_SPARK_DRIVER, "/api/v1/applications"),
  ];
  const historyDriver = [
    ...webEndpoint("Hudi history driver UI", env.TRACKER_TOPOLOGY_SPARK_HISTORY_DRIVER),
    ...webEndpoint("Hudi history applications JSON", env.TRACKER_TOPOLOGY_SPARK_HISTORY_DRIVER, "/api/v1/applications"),
  ];
  const s3Origin = sparkUIOrigin(env.TRACKER_TOPOLOGY_MINIO);
  const minio = [
    ...webEndpoint("MinIO Console", env.TRACKER_TOPOLOGY_MINIO_CONSOLE),
    ...webEndpoint("MinIO health", env.TRACKER_TOPOLOGY_MINIO, "/minio/health/live"),
    ...(s3Origin ? [{ label: "S3 API", address: s3Origin }] : []),
  ];
  const bucket = env.TRACKER_TOPOLOGY_MINIO_BUCKET || "il14";
  const objectPath = (label: string, path: string): TopologyEndpoint[] =>
    minio.length && /^[a-z0-9][a-z0-9.-]+$/.test(bucket) ? [{ label, address: `s3a://${bucket}/${path}` }] : [];
  const kafka = tcpAddress(env.TRACKER_TOPOLOGY_KAFKA);
  const broker = kafka ? [{ label: "Kafka bootstrap server", address: `${kafka.host}:${kafka.port}` }] : [];
  const kafkaUI = webEndpoint("Kafka UI", env.TRACKER_TOPOLOGY_KAFKA_UI || env.TRACKER_TOPOLOGY_KAFKA_UI_DIRECT,
    "/", env.TRACKER_TOPOLOGY_KAFKA_UI_DIRECT);
  const positions = [{ label: "Kafka topic", address: "positions_vehicules" }];
  const stopTimes = [
    { label: "Kafka predictions topic", address: "predictions_arrets" },
    { label: "Kafka schedules topic", address: "horaires_theoriques" },
  ];
  const tracker = (label: string, path: string): TopologyEndpoint[] => env.TRACKER_TOPOLOGY_TRACKER
    ? webEndpoint(label, env.TRACKER_TOPOLOGY_TRACKER, path, env.TRACKER_TOPOLOGY_TRACKER_DIRECT)
    : [{ label, address: path, href: path }];
  const endpoints: Record<string, TopologyEndpoint[]> = {
    mbta: webEndpoint("MBTA vehicles JSON", "https://api-v3.mbta.com", "/vehicles?page%5Blimit%5D=1"),
    producer: [...broker, ...positions],
    "stop-producer": [...broker, ...stopTimes],
    kafka: [...broker, ...kafkaUI],
    "kafka-ui": kafkaUI,
    "spark-controls": webEndpoint("Open Spark Controls", env.TRACKER_TOPOLOGY_SPARK_CONTROLS),
    "batch-runtime": webEndpoint("Batch Spark driver UI", env.TRACKER_TOPOLOGY_SPARK_BATCH_DRIVER),
    "gold-jobs": webEndpoint("Batch Spark driver UI", env.TRACKER_TOPOLOGY_SPARK_BATCH_DRIVER),
    bronze: [...objectPath("Bronze prefix", "bronze/"), ...minio],
    "historical-bronze": [...objectPath("LAMP Bronze prefix", "bronze/lamp/"), ...objectPath("GTFS reference prefix", "reference/gtfs/"), ...minio],
    live: driver,
    history: [...historyDriver, ...objectPath("Hudi vehicle history table", "silver/vehicle_positions_v1")],
    forecast: [...broker, ...stopTimes],
    "positions-app": driver,
    minio,
    postgres: postgresEndpoint(env.TRACKER_DATABASE_URL),
    silver: [...objectPath("Hudi table path", "silver/vehicle_positions_v1"), ...minio],
    "forecast-silver": [...objectPath("Matched stop times", "silver/mbta_stop_delays_v1"), ...minio],
    "observed-silver": [...objectPath("Observed stop delays", "silver/mbta_observed_stop_delays_v1"), ...minio],
    gold: [...objectPath("Gold prefix", "gold/"), ...minio],
    refresh: [{ label: "PostgreSQL serving table", address: "il14_route_hourly" }],
    airflow: [
      ...webEndpoint("Airflow UI", env.TRACKER_TOPOLOGY_AIRFLOW, "/", env.TRACKER_TOPOLOGY_AIRFLOW_DIRECT),
      ...webEndpoint("Airflow health JSON", env.TRACKER_TOPOLOGY_AIRFLOW, "/api/v2/monitor/health", env.TRACKER_TOPOLOGY_AIRFLOW_DIRECT),
    ],
    tracker: [
      ...tracker("Live tracker", "/"),
      ...tracker("Hudi Time Travel", "/lakehouse"),
      ...tracker("Tracker topology JSON", "/api/topology"),
    ],
    grafana: [
      ...webEndpoint("Grafana UI", env.TRACKER_TOPOLOGY_GRAFANA, "/", env.TRACKER_TOPOLOGY_GRAFANA_DIRECT),
      ...webEndpoint("IL-14 transit dashboard", env.TRACKER_TOPOLOGY_GRAFANA, "/d/il14-transit-overview", env.TRACKER_TOPOLOGY_GRAFANA_DIRECT),
      ...webEndpoint("Grafana health JSON", env.TRACKER_TOPOLOGY_GRAFANA, "/api/health", env.TRACKER_TOPOLOGY_GRAFANA_DIRECT),
    ],
  };
  for (const node of cluster ?? []) {
    if (node.role === "Driver") {
      endpoints[node.id] = node.id === "driver-history" ? historyDriver : driver;
      continue;
    }
    if (node.role === "ZooKeeper") {
      const address = node.address;
      endpoints[node.id] = address ? [{ label: "ZooKeeper client (TCP)", address },
        { label: "Read-only status command", address: "printf srvr | nc -w 3 " + address.replace(":", " ") }] : [];
      continue;
    }
    endpoints[node.id] = [
      ...webEndpoint("Spark " + node.role + " UI", node.uiAddress),
      ...webEndpoint("Spark " + node.role + " status JSON", node.uiAddress, "/json/"),
      ...(node.address ? [{ label: "Spark RPC", address: node.address }] : []),
    ];
  }
  return endpoints;
}

export function endpointDirectory(): EndpointGroup[] {
  const env = process.env;
  const cluster: EndpointNode[] = [
    ...sparkEndpoints(env.TRACKER_TOPOLOGY_SPARK_MASTERS, "Master").map((node) => ({ ...node, role: "Master" as const, address: null })),
    ...sparkEndpoints(env.TRACKER_TOPOLOGY_SPARK_WORKERS, "Worker").map((node) => ({ ...node, role: "Worker" as const, address: null })),
    { id: "driver-live", name: "Live Spark Driver", role: "Driver", uiAddress: sparkUIOrigin(env.TRACKER_TOPOLOGY_SPARK_DRIVER), address: null },
    { id: "driver-history", name: "Hudi History Spark Driver", role: "Driver", uiAddress: sparkUIOrigin(env.TRACKER_TOPOLOGY_SPARK_HISTORY_DRIVER), address: null },
  ];
  const zoo = tcpAddress(env.TRACKER_TOPOLOGY_ZOOKEEPER);
  cluster.push({ id: "zookeeper", name: "ZooKeeper", role: "ZooKeeper", uiAddress: null, address: zoo ? `${zoo.host}:${zoo.port}` : null });
  const endpoints = topologyEndpoints(cluster);
  const groups: { title: string; ids: string[] }[] = [
    { title: "Dashboards and tracker", ids: ["grafana", "tracker"] },
    { title: "Spark cluster", ids: [...(endpoints["spark-controls"].length ? ["spark-controls"] : []), ...cluster.map((node) => node.id)] },
    { title: "Brokers and storage", ids: ["kafka", ...(endpoints["kafka-ui"].length ? ["kafka-ui"] : []), "minio", "postgres", "silver", "forecast-silver", "observed-silver", "gold", "bronze", "historical-bronze"] },
    { title: "Acquisition and jobs", ids: ["airflow", "batch-runtime", "gold-jobs", "mbta", "producer", "stop-producer", "live", "history", "forecast", "refresh"] },
  ];
  return groups.map(({ title, ids }) => ({
    title,
    components: ids.map((id) => {
      if (id === "spark-controls") return {
        id, title: "Spark Controls", description: "Private console for Masters and Workers", endpoints: endpoints[id],
      };
      const node = cluster.find((item) => item.id === id);
      if (node) return {
        id, title: node.role === "Master" || node.role === "Worker" ? `${node.name} · Spark ${node.role}` : node.name,
        description: "", endpoints: endpoints[id] ?? [],
      };
      const component = graph.find((item) => item.id === id);
      return { id, title: component?.title ?? id, description: component?.subtitle ?? "", endpoints: endpoints[id] ?? [] };
    }),
  }));
}
