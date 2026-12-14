import { readFile, stat } from "node:fs/promises";
import { join } from "node:path";
import type { HudiHistory } from "@/lib/hudi-history";

export const dynamic = "force-dynamic";
export const runtime = "nodejs";

let cached: { revision: string; payload: HudiHistory } | undefined;

export async function GET() {
  const path = process.env.TRACKER_HUDI_HISTORY_FILE || join(process.cwd(), ".data", "hudi-history.json");
  try {
    const info = await stat(path);
    const revision = `${path}:${info.ino}:${info.mtimeMs}:${info.size}`;
    if (cached?.revision !== revision) {
      if (info.size > 4_000_000) throw new Error("Unexpected export size");
      const payload: HudiHistory = JSON.parse(await readFile(path, "utf8"));
      if (payload.version !== 1 || !payload.tables?.length) throw new Error("Invalid Hudi export");
      cached = { revision, payload };
    }
    return Response.json(cached.payload, { headers: { "Cache-Control": "no-store" } });
  } catch (error) {
    return Response.json({ error: (error as NodeJS.ErrnoException).code === "ENOENT"
      ? "No Hudi history export is available yet." : "The Hudi history export could not be loaded." }, { status: 503 });
  }
}
