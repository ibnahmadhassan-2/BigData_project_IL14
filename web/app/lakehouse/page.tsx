import type { Metadata } from "next";
import { HudiExplorer } from "@/components/hudi-explorer";

export const metadata: Metadata = {
  title: "Hudi Time Travel | Boston Transit",
  description: "Explore committed versions of the Boston Transit Silver and Gold Hudi tables.",
};

export default function LakehousePage() {
  return <HudiExplorer />;
}
