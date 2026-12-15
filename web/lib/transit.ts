export type Point = [longitude: number, latitude: number];
export type DirectionId = 0 | 1;
export type DirectionFilter = DirectionId | "all";
export type Stop = { id: string; name: string; coordinates: Point };

export type Direction = {
  id: DirectionId;
  destination: string;
  paths: Point[][];
  stops: Stop[];
};

export type BusRoute = { id: string; number: string; name: string; destinations: [string, string] };

export type Vehicle = {
  routeId: string;
  id: string;
  label: string;
  tripId: string;
  direction: DirectionId | null;
  coordinates: Point;
  observedAt: number;
};

export type Arrival = {
  id: string;
  stopId: string;
  stopName?: string;
  tripId: string;
  vehicleId: string | null;
  direction: DirectionId | null;
  expected: number;
  scheduled: number | null;
  delay: number | null;
};

export type TrackerSnapshot = {
  vehicles: Vehicle[];
  arrivals: Arrival[];
  arrivalsAvailable: boolean;
  fetchedAt: number;
  source: "mbta" | "pipeline";
};

export const pollSeconds = 3;
export const stalePositionMs = 120_000;
export const expiredPositionMs = 300_000;
const clock = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", hour: "numeric", minute: "2-digit",
});
const arrivalClock = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", hour: "numeric", minute: "2-digit", second: "2-digit",
});

export function stopsFor(directions: Direction[], filter: DirectionFilter) {
  const active = directions.filter((direction) => filter === "all" || direction.id === filter);
  return [...new Map(active.flatMap((direction) => direction.stops.map((stop) => [stop.id, stop]))).values()];
}

export function destinationLabel(direction: DirectionId | null, route?: BusRoute) {
  return direction === null || !route ? "Direction pending" : `Toward ${route.destinations[direction]}`;
}

export function timeLabel(time: number, withSeconds = false) {
  return (withSeconds ? arrivalClock : clock).format(time);
}

export function etaLabel(seconds: number) {
  return seconds < 45 ? "Due now" : `${Math.ceil(seconds / 60)} min`;
}

export function delayLabel(seconds: number | null) {
  if (seconds === null) return { tone: "unknown", text: "No schedule" };
  if (Math.abs(seconds) < 45) return { tone: "on-time", text: "On time" };
  const minutes = Math.round(Math.abs(seconds) / 60);
  return seconds > 0
    ? { tone: "late", text: `${minutes} min late` }
    : { tone: "early", text: `${minutes} min early` };
}
