import { topologySnapshot } from "@/lib/topology-health";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

export async function GET() {
  return Response.json(await topologySnapshot("system"), {
    headers: { "Cache-Control": "no-store" },
  });
}
