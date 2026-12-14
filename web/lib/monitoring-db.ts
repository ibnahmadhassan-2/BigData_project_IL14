import { memoFeed, readFeed } from "./mbta-feed";
import { trackerPool } from "./tracker-db";

export const liveQuery = "il14_positions_postgres";
export const historyQuery = "il14_positions";
type QueryName = typeof liveQuery | typeof historyQuery;
type StreamState = "Running" | "Idle" | "Starting" | "Stopped" | "Failed" | "No recent signal" | "Unavailable";
type RouteStatus = "Reporting" | "No recent MBTA GPS" | "Spark processing delay" | "PostgreSQL publish failed" | "MBTA ahead · stage unknown" | "MBTA check unavailable";
type TimestampBasis = "broker" | "producer";

export type PipelineBatch = {
  query: QueryName;
  id: number;
  at: string;
  events: number | null;
  backlog: number | null;
  durationMs: number | null;
  rejected: number | null;
  hudiCommitted: boolean | null;
  hudiMs: number | null;
};

export type RouteHealth = {
  routeId: string;
  vehicles: number;
  lastGpsAt: string | null;
  lastKafkaAt: string | null;
  upstreamGpsAt: string | null;
  diagnostic: RouteStatus;
};

export type PipelineHealth = {
  routes: RouteHealth[];
  batches: PipelineBatch[] | null;
  checkedAt: string;
  slowBatchMs: number;
  diagnosticsAvailable: boolean;
  hudi: { lastCommitAt: string | null; failures: number | null; state: StreamState };
  liveState: StreamState;
  latency: { basis: TimestampBasis; samples: number; medianMs: number; p95Ms: number } | null;
};

type Latency = { route: string; basis: TimestampBasis; elapsedMs: number; beforePublishMs: number };
type EventRow = {
  query: QueryName;
  kind: "started" | "idle" | "stream_failed" | "stopped" | "hudi_commit" | "hudi_write_failed" | "postgres_published" | "postgres_publish_failed";
  at: Date;
  details: { routes?: string[]; latencies?: Latency[] };
};
type RouteRow = Omit<RouteHealth, "upstreamGpsAt" | "diagnostic" | "lastGpsAt" | "lastKafkaAt"> & {
  lastGpsAt: Date | null;
  lastKafkaAt: Date | null;
};
type BatchRow = Omit<PipelineBatch, "at"> & { at: Date };

const fiveMinutesMs = 5 * 60_000;
const freshnessMs = 120_000;
const readUpstream = memoFeed(15_000, async (routeList) => {
  const { data } = await readFeed("vehicles", { "filter[route]": routeList, "page[limit]": "1000" }, 3200);
  const routes = new Map<string, number>();
  for (const row of data) {
    const route = row.relationships?.route?.data?.id;
    const { updated_at, latitude, longitude } = row.attributes;
    if (!route || typeof updated_at !== "string" || typeof latitude !== "number" || typeof longitude !== "number") continue;
    const time = Date.parse(updated_at);
    if (Number.isFinite(time)) routes.set(route, Math.max(time, routes.get(route) ?? 0));
  }
  return routes;
});

function optionalRelation(error: unknown) {
  if ((error as { code?: string }).code === "42P01") return null;
  throw error;
}

function stateFor(query: QueryName, events: EventRow[] | null, batch: PipelineBatch | undefined, now: number): StreamState {
  if (!events) return "Unavailable";
  const state = events.find((item) => item.query === query && ["started", "idle", "stream_failed", "stopped"].includes(item.kind));
  if (state?.kind === "stream_failed") return "Failed";
  if (state?.kind === "stopped") return "Stopped";
  const batchAt = batch ? Date.parse(batch.at) : 0;
  const stateAt = state?.at.getTime() ?? 0;
  if (batchAt >= stateAt && now - batchAt <= 60_000) return "Running";
  if (now - stateAt > 60_000) return "No recent signal";
  return state?.kind === "idle" ? "Idle" : "Starting";
}

function rank(values: number[], percentile: number) {
  return values[Math.max(0, Math.ceil(values.length * percentile) - 1)];
}

export async function loadPipelineHealth(database: string): Promise<PipelineHealth> {
  const db = trackerPool(database);
  const configured = Number(process.env.TRACKER_SLOW_BATCH_SECONDS ?? 30);
  const slowBatchMs = (Number.isFinite(configured) && configured >= 1 && configured <= 600 ? configured : 30) * 1000;
  const [routeRows, batchRows, eventRows] = await Promise.all([
    db.query<RouteRow>(`
      SELECT route_id AS "routeId",
        count(*) FILTER (WHERE vehicle_timestamp >= now() - interval '2 minutes')::int AS vehicles,
        max(vehicle_timestamp) AS "lastGpsAt",
        max(kafka_timestamp) AS "lastKafkaAt"
      FROM public.il14_latest_vehicle_positions
      WHERE vehicle_timestamp >= now() - interval '1 day'
      GROUP BY route_id
      ORDER BY vehicles DESC, route_id
    `),
    db.query<BatchRow>(`
      SELECT query_name AS query, batch_id::float8 AS id, completed_at AS at,
        kafka_events::float8 AS events, kafka_backlog::float8 AS backlog, duration_ms AS "durationMs",
        rejected_records AS rejected, hudi_committed AS "hudiCommitted", hudi_ms AS "hudiMs"
      FROM public.il14_pipeline_batches
      WHERE completed_at >= now() - interval '15 minutes'
      ORDER BY completed_at DESC, batch_id DESC
      LIMIT 500
    `).catch(optionalRelation),
    db.query<EventRow>(`
      SELECT query_name AS query, kind, observed_at AS at, details
      FROM public.il14_pipeline_events
      WHERE (observed_at >= now() - interval '15 minutes'
             AND (kind <> 'postgres_published' OR observed_at >= now() - interval '5 minutes'))
        OR id = (SELECT id FROM public.il14_pipeline_events WHERE kind = 'hudi_commit' ORDER BY observed_at DESC, id DESC LIMIT 1)
      ORDER BY observed_at DESC, id DESC
    `).catch(optionalRelation),
  ]);

  const configuredRoutes = (process.env.TRACKER_MONITORED_ROUTES ?? "").split(",").map((route) => route.trim()).filter(Boolean);
  const routeIds = [...new Set([...routeRows.rows.map((route) => route.routeId), ...configuredRoutes])].sort();
  const upstream = routeIds.length ? await readUpstream(routeIds.join(",")).catch(() => null) : null;
  const now = Date.now();
  const batches = batchRows?.rows.map((row) => ({ ...row, at: row.at.toISOString() })) ?? null;
  const events = eventRows?.rows ?? null;
  const live = batches?.find((batch) => batch.query === liveQuery);
  const history = batches?.find((batch) => batch.query === historyQuery);
  const recent = events?.filter((event) => event.at.getTime() >= now - fiveMinutesMs) ?? [];
  const samples = recent.flatMap((event) => event.details.latencies ?? []);
  const brokerSamples = samples.filter((sample) => sample.basis === "broker");
  const latencyBasis = brokerSamples.length ? "broker" : "producer";
  const values = (brokerSamples.length ? brokerSamples : samples).map((sample) => sample.elapsedMs).sort((a, b) => a - b);
  const signals = new Map<string, EventRow>();
  for (const event of recent) {
    if (event.kind !== "postgres_publish_failed" && event.kind !== "postgres_published") continue;
    for (const route of event.details.routes ?? []) {
      if (!signals.has(route)) signals.set(route, event);
    }
  }
  const stored = new Map(routeRows.rows.map((row) => [row.routeId, row]));
  const routes = routeIds.map((routeId): RouteHealth => {
    const row = stored.get(routeId);
    const upstreamTime = upstream?.get(routeId);
    const upstreamAge = now - (upstreamTime ?? 0);
    const behindMs = (upstreamTime ?? 0) - (row?.lastGpsAt?.getTime() ?? 0);
    const signal = signals.get(routeId);
    const lateSparkSample = signal?.details.latencies?.some((sample) => sample.route === routeId &&
      sample.basis === "broker" && sample.beforePublishMs > slowBatchMs);
    let diagnostic: RouteStatus = "Reporting";
    if (signal?.kind === "postgres_publish_failed") diagnostic = "PostgreSQL publish failed";
    else if (!upstream) diagnostic = "MBTA check unavailable";
    else if (upstreamAge > freshnessMs) diagnostic = "No recent MBTA GPS";
    else if (!row?.vehicles || behindMs > slowBatchMs) {
      diagnostic = lateSparkSample ? "Spark processing delay" : "MBTA ahead · stage unknown";
    }
    return {
      routeId, vehicles: row?.vehicles ?? 0, diagnostic,
      lastGpsAt: row?.lastGpsAt?.toISOString() ?? null,
      lastKafkaAt: row?.lastKafkaAt?.toISOString() ?? null,
      upstreamGpsAt: upstreamTime ? new Date(upstreamTime).toISOString() : null,
    };
  }).sort((a, b) => b.vehicles - a.vehicles || a.routeId.localeCompare(b.routeId, "en", { numeric: true }));

  return {
    routes, batches, checkedAt: new Date(now).toISOString(), slowBatchMs,
    diagnosticsAvailable: events !== null,
    hudi: {
      lastCommitAt: events?.find((event) => event.kind === "hudi_commit")?.at.toISOString() ?? null,
      failures: events?.filter((event) => event.kind === "hudi_write_failed").length ?? null,
      state: stateFor(historyQuery, events, history, now),
    },
    liveState: stateFor(liveQuery, events, live, now),
    latency: values.length ? { basis: latencyBasis, samples: values.length, medianMs: rank(values, .5), p95Ms: rank(values, .95) } : null,
  };
}
