export type ComponentStatus = "Online" | "Offline" | "Active" | "Standby" | "Recovering" | "Unknown";
export type ComponentHealth = { status: ComponentStatus; detail: string; unreachable?: boolean };
export type TopologyEvent = { id: string; component: string; message: string; at: string; severity: "failure" | "recovery" | "info" };
export type TopologyEndpoint = { label: string; address: string; href?: string };
export type EndpointGroup = {
  title: string;
  components: { id: string; title: string; description: string; endpoints: TopologyEndpoint[] }[];
};
export type ClusterNode = ComponentHealth & {
  id: string;
  name: string;
  role: "Master" | "Worker" | "ZooKeeper" | "Driver";
  address: string | null;
  uiAddress: string | null;
  registeredMaster: string | null;
  registeredMasterId: string | null;
  resources: { usedCores: number | null; cores: number | null; usedMemoryMiB: number | null; memoryMiB: number | null } | null;
  applicationIds: string[];
};
export type SparkFailover = {
  at: string;
  from: { id: string; name: string };
  to: { id: string; name: string };
  beforeApplication: string | null;
  afterApplication: string | null;
  survivingWorkers: string[];
};
export type TopologySnapshot = {
  checkedAt: string;
  components: Record<string, ComponentHealth>;
  cluster: ClusterNode[] | null;
  applicationId: string | null;
  applicationIds?: { live: string | null; history: string | null };
  writes: { postgres: string | null; hudi: string | null };
  events: TopologyEvent[];
  clusterEvents: TopologyEvent[];
  failover: SparkFailover | null;
  clusterHistoryAvailable: boolean;
  endpoints: Record<string, TopologyEndpoint[]>;
};

export const graph = [
  { id: "mbta", title: "MBTA V3", subtitle: "Vehicles · stop times", kind: "source", x: 96, y: 235 },
  { id: "producer", title: "Position producer", subtitle: "Vehicle polling", kind: "source", x: 286, y: 161 },
  { id: "stop-producer", title: "Stop-times producer", subtitle: "Schedules · predictions", kind: "source", x: 286, y: 320 },
  { id: "airflow", title: "Apache Airflow", subtitle: "Batch orchestration", kind: "orchestration", x: 96, y: 448 },
  { id: "batch-runtime", title: "Batch Spark runtime", subtitle: "Historical and ML jobs", kind: "spark", x: 286, y: 448 },
  { id: "kafka-ui", title: "Kafka UI", subtitle: "Topics · consumer groups", kind: "app", x: 477, y: 94 },
  { id: "kafka", title: "Apache Kafka", subtitle: "Positions · arrivals", kind: "queue", x: 477, y: 235 },
  { id: "bronze", title: "Bronze archiver", subtitle: "Kafka messages → JSONL", kind: "storage", x: 477, y: 448 },
  { id: "live", title: "Spark live query", subtitle: "Latest positions", kind: "spark", x: 666, y: 94 },
  { id: "history", title: "Spark history query", subtitle: "Validated GPS history", kind: "spark", x: 666, y: 211 },
  { id: "forecast", title: "Spark MBTA query", subtitle: "Forecasts · route metrics", kind: "spark", x: 666, y: 329 },
  { id: "minio", title: "MinIO", subtitle: "Bronze and Hudi storage", kind: "storage", x: 666, y: 448 },
  { id: "postgres", title: "PostgreSQL", subtitle: "Serving database", kind: "storage", x: 854, y: 94 },
  { id: "silver", title: "Hudi Silver", subtitle: "Vehicle history on MinIO", kind: "storage", x: 854, y: 211 },
  { id: "gold", title: "Hudi Gold", subtitle: "Delays · ML predictions", kind: "storage", x: 854, y: 329 },
  { id: "tracker", title: "Boston Transit", subtitle: "Website", kind: "app", x: 1042, y: 94 },
  { id: "grafana", title: "Grafana", subtitle: "Operations dashboard", kind: "app", x: 1042, y: 211 },
  { id: "refresh", title: "Reporting refresh", subtitle: "Hudi snapshots → SQL", kind: "spark", x: 1042, y: 329 },
] as const;

export const links = [
  ["mbta", "producer"], ["mbta", "stop-producer"], ["producer", "kafka"], ["stop-producer", "kafka"],
  ["kafka", "live"], ["kafka", "history"], ["kafka", "forecast"], ["kafka", "bronze"], ["kafka", "kafka-ui"],
  ["live", "postgres"], ["history", "silver"], ["forecast", "gold"], ["bronze", "minio"],
  ["silver", "minio"], ["gold", "minio"], ["gold", "refresh"], ["refresh", "postgres"],
  ["postgres", "tracker"], ["postgres", "grafana"], ["airflow", "batch-runtime"],
] as const;

export const graphWidth = 1144;
export const graphHeight = 516;
export const nodeWidth = 156;
export const nodeHeight = 80;
