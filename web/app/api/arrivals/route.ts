import { loadMbtaTripArrivals } from "@/lib/tracker-mbta";
import { listBusRoutes } from "@/lib/tracker-routes";

export const dynamic = "force-dynamic";

export async function GET(request: Request) {
  const headers = { "Cache-Control": "no-store" };
  const params = new URL(request.url).searchParams;
  const route = params.get("route") ?? "";
  const trip = params.get("trip") ?? "";
  const vehicle = params.get("vehicle") ?? "";
  if (![route, trip, vehicle].every((id) => id.trim() && id.length <= 128)) {
    return Response.json({ error: "A route, trip, and vehicle are required." }, { status: 400, headers });
  }
  try {
    if (!(await listBusRoutes("bus")).some((item) => item.id === route)) {
      return Response.json({ error: "Unknown route." }, { status: 404, headers });
    }
    return Response.json({ arrivals: await loadMbtaTripArrivals(route, trip, vehicle) }, { headers });
  } catch {
    return Response.json({ error: "MBTA arrival estimates are temporarily unavailable." }, { status: 503, headers });
  }
}
