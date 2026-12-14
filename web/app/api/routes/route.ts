import { listBusRoutes, loadRouteDirections } from "@/lib/tracker-routes";

export const dynamic = "force-dynamic";

export async function GET(request: Request) {
  const id = new URL(request.url).searchParams.get("route");
  try {
    const routes = await listBusRoutes("bus");
    if (id === null) return Response.json(routes);
    if (!routes.some((route) => route.id === id)) return Response.json({ error: "Unknown route" }, { status: 404 });
    return Response.json(await loadRouteDirections(id));
  } catch {
    return Response.json({ error: "MBTA route data unavailable" }, { status: 503 });
  }
}
