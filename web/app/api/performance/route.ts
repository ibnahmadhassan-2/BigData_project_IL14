import { readFile, stat } from "node:fs/promises";
import { join } from "node:path";
import type { ObservedHour, RoutePerformance } from "@/lib/performance";

export const dynamic = "force-dynamic";

const snapshotPath = join(process.cwd(), ".data", "observed-performance.json");
let snapshot: { version: number; exportedAt: string; routes: Map<string, ObservedHour[]> } | undefined;

export async function GET(request: Request) {
  const routeId = new URL(request.url).searchParams.get("route");
  if (!routeId) return Response.json({ error: "Select a bus route" }, { status: 400 });

  try {
    const { mtimeMs } = await stat(snapshotPath);
    if (mtimeMs !== snapshot?.version) {
      const { exportedAt, hours }: RoutePerformance = JSON.parse(await readFile(snapshotPath, "utf-8"));
      const routes = new Map<string, ObservedHour[]>();
      for (const hour of hours) {
        const routeHours = routes.get(hour.routeId);
        if (routeHours) routeHours.push(hour);
        else routes.set(hour.routeId, [hour]);
      }
      snapshot = { version: mtimeMs, exportedAt, routes };
    }
    return Response.json({
      exportedAt: snapshot.exportedAt,
      hours: snapshot.routes.get(routeId) ?? [],
    } satisfies RoutePerformance);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === "ENOENT") {
      return Response.json({ error: "No observed Gold snapshot has been loaded" }, { status: 503 });
    }
    return Response.json({ error: "Observed Gold snapshot is unavailable" }, { status: 500 });
  }
}
