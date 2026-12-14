"use client";

import { ArrowUpRight, Clipboard, Search } from "lucide-react";
import { useState } from "react";
import type { EndpointGroup } from "@/lib/topology";

export function EndpointDirectory({ groups }: { groups: EndpointGroup[] }) {
  const [query, setQuery] = useState("");
  const [notice, setNotice] = useState("");
  const search = query.trim().toLowerCase().split(/\s+/).filter(Boolean);
  const visible = groups.map((group) => ({
    ...group,
    components: group.components.filter((component) => {
      const text = [group.title, component.title, component.description,
        ...component.endpoints.flatMap(({ label, address }) => [label, address])].join(" ").toLowerCase();
      return search.every((term) => text.includes(term));
    }),
  })).filter((group) => group.components.length > 0);

  async function copy(label: string, value: string, button: HTMLButtonElement) {
    try {
      if (navigator.clipboard) {
        await navigator.clipboard.writeText(value);
      } else {
        // The tracker can also run over plain HTTP on the tailnet.
        const selection = document.createElement("textarea");
        selection.value = value;
        selection.className = "endpoint-clipboard";
        selection.readOnly = true;
        document.body.append(selection);
        try {
          selection.select();
          if (!document.execCommand("copy")) throw new Error("Copy unavailable");
        } finally {
          selection.remove();
          button.focus();
        }
      }
      setNotice(label + " copied.");
    } catch {
      setNotice("Clipboard unavailable. Select the address to copy it.");
    }
  }

  return <div className="endpoint-directory">
    <div className="monitor-panel endpoint-directory-toolbar">
      <div><h2>Service directory</h2><p>Use HTTPS domains from your browser. Direct private IPs require Tailscale. VPS loopback addresses work from the server or through SSH forwarding.</p></div>
      <label className="endpoint-search"><Search size={17} /><input type="search" aria-label="Search endpoints"
        placeholder="Find a service or address" value={query} onChange={(event) => setQuery(event.target.value)} /></label>
    </div>
    <p className="endpoint-notice" role="status">{notice}</p>
    {visible.map((group) => <section key={group.title} className="endpoint-group" aria-label={group.title}>
      <h2>{group.title}</h2>
      <div className="endpoint-cards">
        {group.components.map((component) => <article key={component.id} className="monitor-panel endpoint-card">
          <h3>{component.title}</h3>
          {component.description && <p>{component.description}</p>}
          {component.endpoints.length ? <ul>
            {component.endpoints.map(({ label, address, href }) => <li key={label}>
              <div><span>{label}</span><code>{address}</code></div>
              <div className="endpoint-actions">
                {href && <a className="monitor-entry" href={href} target="_blank" rel="noreferrer"
                  aria-label={"Open " + component.title + " " + label + " in a new tab"}><ArrowUpRight size={15} /> Open</a>}
                <button type="button" className="monitor-entry" aria-label={"Copy " + label + " for " + component.title}
                  onClick={(event) => void copy(label, address, event.currentTarget)}><Clipboard size={14} /></button>
              </div>
            </li>)}
          </ul> : <p>Endpoint unconfigured.</p>}
        </article>)}
      </div>
    </section>)}
    {!visible.length && <p className="monitor-notice" role="status">No services match your search.</p>}
  </div>;
}
