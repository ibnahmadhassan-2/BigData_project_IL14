import { expiredPositionMs, pollSeconds, type Arrival, type TrackerSnapshot, type Vehicle } from "./transit";

import { memoFeed, readFeed } from "./mbta-feed";

const readVehicles = memoFeed(pollSeconds * 1_000, async () => readFeed("vehicles", {
  "filter[route_type]": "3", "page[limit]": "1000",
}));
const readPredictions = memoFeed(15_000, async (routeId) => readFeed("predictions", {
  "filter[route]": routeId, include: "schedule", "page[limit]": "1000",
}));

function direction(value: unknown) {
  return value === 0 || value === 1 ? value : null;
}

function timestamp(value: unknown) {
  if (typeof value !== "string") return null;
  const ms = Date.parse(value);
  return Number.isFinite(ms) ? ms : null;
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

  const arrivals: Arrival[] = [];
  if (predictions.status === "fulfilled" && predictions.value) {
    const { data, included = [] } = predictions.value;
    const schedules = new Map(included.filter((row) => row.type === "schedule").map((row) => [row.id, row]));
    const vehicleByTrip = new Map(vehicles.map((vehicle) => [vehicle.tripId, vehicle.id]));
    for (const row of data) {
      const expected = timestamp(row.attributes.arrival_time);
      const { stop, trip, vehicle, schedule } = row.relationships ?? {};
      const stopId = stop?.data?.id;
      const tripId = trip?.data?.id;
      if (!stopId || !tripId || expected === null || expected < fetchedAt ||
          expected > fetchedAt + 3_600_000 ||
          row.attributes.schedule_relationship === "CANCELLED" ||
          row.attributes.schedule_relationship === "SKIPPED") continue;
      const scheduled = timestamp(schedules.get(schedule?.data?.id ?? "")?.attributes.arrival_time);
      arrivals.push({
        id: row.id, stopId, tripId, vehicleId: vehicle?.data?.id ?? vehicleByTrip.get(tripId) ?? null,
        direction: direction(row.attributes.direction_id), expected, scheduled,
        delay: scheduled === null ? null : Math.trunc((expected - scheduled) / 1_000),
      });
    }
    arrivals.sort((a, b) => a.expected - b.expected);
  }

  return { vehicles, arrivals, fetchedAt, arrivalsAvailable: Boolean(routeId) && predictions.status === "fulfilled", source: "mbta" };
}
