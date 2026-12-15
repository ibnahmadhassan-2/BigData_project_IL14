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
  { id: "mbta", title: "MBTA V3", subtitle: "Vehicles · stop times", kind: "source", x: 96, y: 211 },
  { id: "producer", title: "Position producer", subtitle: "Vehicle polling", kind: "source", x: 286, y: 94 },
  { id: "stop-producer", title: "Stop-times producer", subtitle: "Schedules · predictions", kind: "source", x: 286, y: 211 },
  { id: "airflow", title: "Apache Airflow", subtitle: "Batch orchestration", kind: "orchestration", x: 96, y: 448 },
  { id: "historical-source", title: "MBTA LAMP + GTFS", subtitle: "Observed arrivals · schedules", kind: "source", x: 96, y: 566 },
  { id: "historical-bronze", title: "Historical Bronze", subtitle: "Raw files on MinIO", kind: "storage", x: 286, y: 566 },
  { id: "batch-runtime", title: "Spark historical job", subtitle: "Match actual stops to GTFS", kind: "spark", x: 477, y: 566 },
  { id: "gold-jobs", title: "Spark batch analytics", subtitle: "Hourly KPIs · MLlib", kind: "spark", x: 1042, y: 448 },
  { id: "kafka-ui", title: "Kafka UI", subtitle: "Topics · consumer groups", kind: "app", x: 477, y: 94 },
  { id: "kafka", title: "Apache Kafka", subtitle: "Positions · arrivals", kind: "queue", x: 477, y: 211 },
  { id: "bronze", title: "Bronze archiver", subtitle: "Kafka messages → JSONL", kind: "storage", x: 477, y: 329 },
  { id: "live", title: "Spark live query", subtitle: "Latest positions", kind: "spark", x: 666, y: 94 },
  { id: "history", title: "Spark history query", subtitle: "Validated GPS history", kind: "spark", x: 666, y: 211 },
  { id: "forecast", title: "Spark MBTA query", subtitle: "Match schedules to forecasts", kind: "spark", x: 666, y: 329 },
  { id: "minio", title: "MinIO", subtitle: "Bronze and Hudi storage", kind: "storage", x: 666, y: 448 },
  { id: "postgres", title: "PostgreSQL", subtitle: "Serving database", kind: "storage", x: 1042, y: 94 },
  { id: "silver", title: "GPS Silver", subtitle: "Vehicle history on MinIO", kind: "storage", x: 854, y: 211 },
  { id: "forecast-silver", title: "Stop-times Silver", subtitle: "Schedules · matched forecasts", kind: "storage", x: 854, y: 329 },
  { id: "observed-silver", title: "Observed Silver", subtitle: "Actual arrivals · delays", kind: "storage", x: 854, y: 566 },
  { id: "gold", title: "Hudi Gold", subtitle: "Delays · ML predictions", kind: "storage", x: 1042, y: 329 },
  { id: "tracker", title: "Boston Transit", subtitle: "Website", kind: "app", x: 1232, y: 94 },
  { id: "grafana", title: "Grafana", subtitle: "Operations dashboard", kind: "app", x: 1232, y: 211 },
  { id: "refresh", title: "Reporting refresh", subtitle: "Gold snapshots → SQL", kind: "spark", x: 1232, y: 329 },
] as const;

export const links = [
  ["mbta", "producer"], ["mbta", "stop-producer"], ["producer", "kafka"], ["stop-producer", "kafka"],
  ["kafka", "live"], ["kafka", "history"], ["kafka", "forecast"], ["kafka", "bronze"], ["kafka", "kafka-ui"],
  ["live", "postgres"], ["history", "silver"], ["forecast", "forecast-silver"], ["bronze", "minio"],
  ["historical-source", "historical-bronze"], ["historical-bronze", "batch-runtime"], ["batch-runtime", "observed-silver"],
  ["forecast-silver", "gold-jobs"], ["observed-silver", "gold-jobs"], ["gold-jobs", "gold"], ["gold", "refresh"], ["refresh", "postgres"],
  ["postgres", "tracker"], ["postgres", "grafana"], ["airflow", "historical-bronze"], ["airflow", "batch-runtime"], ["airflow", "gold-jobs"],
] as const;

export const graphWidth = 1334;
export const graphHeight = 632;
export const nodeWidth = 156;
export const nodeHeight = 80;
