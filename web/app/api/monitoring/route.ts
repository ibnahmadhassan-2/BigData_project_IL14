import { loadPipelineHealth } from "@/lib/monitoring-db";

export const dynamic = "force-dynamic";

export async function GET() {
  const headers = { "Cache-Control": "no-store" };
  const database = process.env.TRACKER_DATABASE_URL;
  if (!database) {
    return Response.json({ error: "Connect the tracker to the project database to see pipeline metrics." }, { status: 503, headers });
  }
  try {
    return Response.json(await loadPipelineHealth(database), { headers });
  } catch {
    return Response.json({ error: "The project database or its monitoring data is unavailable." }, { status: 503, headers });
  }
}
