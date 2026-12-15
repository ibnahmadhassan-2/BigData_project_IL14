import { Pool } from "pg";
import {
  expiredPositionMs, stopsFor,
  type Arrival, type Direction, type DirectionId, type TrackerSnapshot, type Vehicle,
} from "./transit";

type PositionRow = {
  vehicle_id: string;
  route_id: string;
  trip_id: string;
  latitude: number;
  longitude: number;
  vehicle_timestamp: Date;
};

type ArrivalRow = {
  record_id: string;
  stop_id: string;
  trip_id: string;
  vehicle_id: string | null;
  predicted_at: Date;
  scheduled_at: Date | null;
  delay_seconds: string | number | null;
};

let pool: Pool | undefined;

export function trackerPool(connectionString: string) {
  if (!pool) {
    pool = new Pool({ connectionString, max: 3, connectionTimeoutMillis: 3_000, statement_timeout: 4_000 });
    pool.on("error", () => console.error("Tracker database connection interrupted"));
  }
  return pool;
}

export async function loadPipelineSnapshot(connectionString: string, routeId: string, directions: Direction[]): Promise<TrackerSnapshot> {
  const db = trackerPool(connectionString);
  const fetchedAt = Date.now();

  const byStop = directions.map((direction) => new Set(stopsFor(directions, direction.id).map((stop) => stop.id)));
  function directionForStop(stopId: string): DirectionId | null {
    const candidates = directions.filter((_, index) => byStop[index].has(stopId));
    return candidates.length === 1 ? candidates[0].id : null;
  }

  const loadArrivals = async () => {
    if (!routeId) return { rows: [], available: false };
    try {
      const { rows } = await db.query<ArrivalRow>(`
        SELECT record_id, stop_id, trip_id, vehicle_id, predicted_at, scheduled_at, delay_seconds
        FROM il14_live_arrivals
        WHERE route_id = $1 AND predicted_at >= $2
        ORDER BY predicted_at
        LIMIT 1000
      `, [routeId, new Date(fetchedAt)]);
      return { rows, available: true };
    } catch (error) {
      if ((error as { code?: string }).code !== "42P01") throw error;
      return { rows: [], available: false };
    }
  };

  const [positions, forecasts] = await Promise.all([
    db.query<PositionRow>(`
      SELECT vehicle_id, route_id, trip_id, latitude, longitude, vehicle_timestamp
      FROM il14_latest_vehicle_positions
      WHERE ($1 = '' OR route_id = $1) AND vehicle_timestamp >= $2
        AND latitude BETWEEN -90 AND 90 AND longitude BETWEEN -180 AND 180
      ORDER BY vehicle_id
    `, [routeId, new Date(fetchedAt - expiredPositionMs)]),
    loadArrivals(),
  ]);

  // The existing position table has trip IDs but no direction field. Only
  // assign a direction if the trip's unambiguous stop forecasts agree.
  const tripDirections = new Map<string, DirectionId | null>();
  for (const forecast of forecasts.rows) {
    const direction = directionForStop(forecast.stop_id);
    if (direction === null) continue;
    if (tripDirections.has(forecast.trip_id) && tripDirections.get(forecast.trip_id) !== direction) {
      tripDirections.set(forecast.trip_id, null);
    } else {
      tripDirections.set(forecast.trip_id, direction);
    }
  }

  const vehicles: Vehicle[] = positions.rows.map((position) => ({
    id: position.vehicle_id, routeId: position.route_id, label: position.vehicle_id, tripId: position.trip_id,
    coordinates: [position.longitude, position.latitude],
    observedAt: position.vehicle_timestamp.getTime(),
    direction: tripDirections.get(position.trip_id) ?? null,
  }));
  const vehicleByTrip = new Map(vehicles.map((vehicle) => [vehicle.tripId, vehicle.id]));
  const arrivals: Arrival[] = forecasts.rows.map((forecast) => ({
    id: forecast.record_id, stopId: forecast.stop_id, tripId: forecast.trip_id,
    vehicleId: forecast.vehicle_id ?? vehicleByTrip.get(forecast.trip_id) ?? null,
    direction: directionForStop(forecast.stop_id) ?? tripDirections.get(forecast.trip_id) ?? null,
    expected: forecast.predicted_at.getTime(), scheduled: forecast.scheduled_at?.getTime() ?? null,
    delay: forecast.delay_seconds === null ? null : Number(forecast.delay_seconds),
  }));

  return { vehicles, arrivals, arrivalsAvailable: forecasts.available, fetchedAt, source: "pipeline" };
}
