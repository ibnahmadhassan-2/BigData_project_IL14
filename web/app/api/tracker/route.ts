import { loadPipelineSnapshot } from "@/lib/tracker-db";
import { loadMbtaSnapshot } from "@/lib/tracker-mbta";

import { listBusRoutes, loadRouteDirections } from "@/lib/tracker-routes";

export const dynamic = "force-dynamic";

export async function GET(request: Request) {
  const headers = { "Cache-Control": "no-store" };
  try {
    const routeId = new URL(request.url).searchParams.get("route") ?? "";
    if (routeId && !(await listBusRoutes("bus")).some((route) => route.id === routeId)) {
      return Response.json({ error: "Unknown route" }, { status: 404, headers });
    }
    const database = process.env.TRACKER_DATABASE_URL;
    const snapshot = database
      ? await loadPipelineSnapshot(database, routeId, routeId ? await loadRouteDirections(routeId).catch(() => []) : [])
      : await loadMbtaSnapshot(routeId);
    return Response.json(snapshot, { headers });
  } catch {
    return Response.json({ error: "Tracker data unavailable" }, { status: 503, headers });
  }
}
