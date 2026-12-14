import { memoFeed, readFeed } from "./mbta-feed";
import type { BusRoute, Direction, DirectionId, Point, Stop } from "./transit";

export const listBusRoutes = memoFeed(300_000, async (): Promise<BusRoute[]> => {
  const { data } = await readFeed("routes", { "filter[type]": "3", "sort": "sort_order", "page[limit]": "200" });
  return data.map(({ id, attributes }) => {
    const names = Array.isArray(attributes.direction_destinations) ? attributes.direction_destinations : [];
    return {
      id,
      number: String(attributes.short_name || id),
      name: String(attributes.long_name || attributes.description || id),
      destinations: [String(names[0] ?? "Direction 0"), String(names[1] ?? "Direction 1")],
    };
  });
});

function decodePolyline(encoded: string): Point[] {
  const points: Point[] = [];
  let index = 0;
  let latitude = 0;
  let longitude = 0;
  function delta() {
    let value = 0;
    let shift = 0;
    let chunk: number;
    do {
      if (index >= encoded.length || shift > 30) throw new Error("Invalid MBTA shape");
      chunk = encoded.charCodeAt(index++) - 63;
      value |= (chunk & 31) << shift;
      shift += 5;
    } while (chunk >= 32);
    return value & 1 ? ~(value >> 1) : value >> 1;
  }
  while (index < encoded.length) {
    latitude += delta();
    longitude += delta();
    points.push([longitude / 100_000, latitude / 100_000]);
  }
  return points;
}

export const loadRouteDirections = memoFeed(300_000, async (id): Promise<Direction[]> => {
  const route = (await listBusRoutes("bus")).find((item) => item.id === id);
  if (!route) throw new Error("Unknown bus route");
  const filter = { "filter[route]": id };
  const [patterns, ...stopFeeds] = await Promise.all([
    readFeed("route_patterns", { ...filter, include: "representative_trip.shape" }),
    ...([0, 1] as const).map((direction) => readFeed("stops", {
      ...filter, "filter[direction_id]": String(direction), "page[limit]": "200",
    })),
  ]);
  const shapes = new Map(patterns.included?.filter((row) => row.type === "shape").map((row) => [row.id, row]));
  const trips = new Map(patterns.included?.filter((row) => row.type === "trip").map((row) => [row.id, row]));
  return ([0, 1] as DirectionId[]).map((direction) => {
    const shapeIds = new Set<string>();
    for (const pattern of patterns.data) {
      if (pattern.relationships?.route?.data?.id !== id || pattern.attributes.direction_id !== direction) continue;
      const trip = trips.get(pattern.relationships?.representative_trip?.data?.id ?? "");
      const shape = trip?.relationships?.shape?.data?.id;
      if (shape) shapeIds.add(shape);
    }
    const paths = [...shapeIds].flatMap((shape) => {
      const polyline = shapes.get(shape)?.attributes.polyline;
      return typeof polyline === "string" && polyline ? [decodePolyline(polyline)] : [];
    });
    const stops: Stop[] = stopFeeds[direction].data.flatMap(({ id, attributes }) => {
      const { latitude, longitude, name } = attributes;
      return typeof name === "string" && typeof latitude === "number" && typeof longitude === "number"
        ? [{ id, name, coordinates: [longitude, latitude] }] : [];
    });
    return { id: direction, destination: route.destinations[direction], paths, stops };
  });
});
