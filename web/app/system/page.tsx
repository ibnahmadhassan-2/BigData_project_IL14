import type { Metadata } from "next";
import { SystemMonitor, type SystemTab } from "@/components/system-monitor";
import { endpointDirectory } from "@/lib/topology-endpoints";

export const metadata: Metadata = {
  title: "System monitoring | Boston Transit",
  description: "Live status of the vehicle-position pipeline, Spark batches and Hudi history.",
};

export const dynamic = "force-dynamic";

export default async function SystemPage({ searchParams }: { searchParams: Promise<{ tab?: string | string[] }> }) {
  const { tab } = await searchParams;
  const initialTab: SystemTab = tab === "endpoints" || tab === "topology" ? tab : "metrics";
  return <SystemMonitor initialTab={initialTab} endpoints={endpointDirectory()} />;
}
