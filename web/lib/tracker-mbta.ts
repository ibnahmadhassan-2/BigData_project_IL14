import { expiredPositionMs, pollSeconds, type Arrival, type TrackerSnapshot, type Vehicle } from "./transit";

import { memoFeed, readFeed } from "./mbta-feed";

const readVehicles = memoFeed(pollSeconds * 1_000, async () => readFeed("vehicles", {
  "filter[route_type]": "3", "page[limit]": "1000",
}));
const readPredictions = memoFeed(15_000, async (routeId) => readFeed("predictions", {
  "filter[route]": routeId, include: "schedule,stop", "page[limit]": "1000",
}));

function direction(value: unknown) {
  return value === 0 || value === 1 ? value : null;
}

function timestamp(value: unknown) {
  if (typeof value !== "string") return null;
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : null;
}

function upcomingArrivals(feed: Awaited<ReturnType<typeof readPredictions>>, now: number, vehicles: Vehicle[] = []) {
  const { data, included = [] } = feed;
  const schedules = new Map(included.filter((row) => row.type === "schedule").map((row) => [row.id, row]));
  const stops = new Map(included.filter((row) => row.type === "stop").map((row) => [row.id, row.attributes.name]));
  const vehicleByTrip = new Map(vehicles.map((vehicle) => [vehicle.tripId, vehicle.id]));
  const arrivals: Arrival[] = [];
  for (const row of data) {
    const expected = timestamp(row.attributes.arrival_time);
    const { stop, trip, vehicle, schedule } = row.relationships ?? {};
    const stopId = stop?.data?.id;
    const tripId = trip?.data?.id;
    if (!stopId || !tripId || expected === null || expected < now || expected > now + 3_600_000 ||
        row.attributes.schedule_relationship === "CANCELLED" || row.attributes.schedule_relationship === "SKIPPED") continue;
    const scheduled = timestamp(schedules.get(schedule?.data?.id ?? "")?.attributes.arrival_time);
    const stopName = stops.get(stopId);
    arrivals.push({
      id: row.id, stopId, stopName: typeof stopName === "string" ? stopName : undefined,
      tripId, vehicleId: vehicle?.data?.id ?? vehicleByTrip.get(tripId) ?? null,
      direction: direction(row.attributes.direction_id), expected, scheduled,
      delay: scheduled === null ? null : Math.trunc((expected - scheduled) / 1_000),
    });
  }
  return arrivals.sort((a, b) => a.expected - b.expected);
}

export async function loadMbtaTripArrivals(routeId: string, tripId: string, vehicleId: string) {
  const feed = await readPredictions(routeId);
  return upcomingArrivals(feed, Date.now()).filter((arrival) => arrival.tripId === tripId &&
    (arrival.vehicleId === null || arrival.vehicleId === vehicleId)).slice(0, 3);
}

export async function loadMbtaSnapshot(routeId: string): Promise<TrackerSnapshot> {
  const [positions, predictions] = await Promise.allSettled([
    readVehicles("bus"),
    routeId ? readPredictions(routeId) : null,
  ]);
  if (positions.status === "rejected") throw positions.reason;
  const fetchedAt = Date.now();
  const vehicles: Vehicle[] = positions.value.data.flatMap((row) => {
    const { latitude, longitude, updated_at, direction_id, label } = row.attributes;
    const observedAt = timestamp(updated_at);
    const tripId = row.relationships?.trip?.data?.id;
    const vehicleRoute = row.relationships?.route?.data?.id;
    if (!vehicleRoute || (routeId && vehicleRoute !== routeId) || !tripId || observedAt === null || observedAt < fetchedAt - expiredPositionMs ||
        typeof latitude !== "number" || !Number.isFinite(latitude) || Math.abs(latitude) > 90 ||
        typeof longitude !== "number" || !Number.isFinite(longitude) || Math.abs(longitude) > 180) {
      return [];
    }
    return [{
      id: row.id, routeId: vehicleRoute, label: typeof label === "string" && label ? label : row.id, tripId,
      direction: direction(direction_id), coordinates: [longitude, latitude], observedAt,
    }];
  });

  const arrivals = predictions.status === "fulfilled" && predictions.value
    ? upcomingArrivals(predictions.value, fetchedAt, vehicles) : [];

  return { vehicles, arrivals, fetchedAt, arrivalsAvailable: Boolean(routeId) && predictions.status === "fulfilled", source: "mbta" };
}
