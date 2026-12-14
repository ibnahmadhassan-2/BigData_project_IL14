"use client";

import { ArrowUpRight } from "lucide-react";
import type { TopologyEndpoint } from "@/lib/topology";

export function TopologyEndpoints({ endpoints }: { endpoints?: TopologyEndpoint[] }) {
  return <div className="topology-endpoints">
    <h4>Endpoints</h4>
    {endpoints?.length ? <ul>
      {endpoints.map(({ label, address, href }) => <li key={label}>
        {href ? <a href={href} target="_blank" rel="noreferrer"><span>{label}</span><ArrowUpRight size={13} /><code>{address}</code></a>
          : <><span>{label}</span><code>{address}</code></>}
      </li>)}
    </ul> : <p>No endpoint configured in the tracker.</p>}
  </div>;
}
