"use client";

import {
  Activity, ArrowDownRight, ArrowRight, BusFront, Clock3, Database, GitBranch, Link2,
  Layers3, RadioTower, Timer, TriangleAlert,
} from "lucide-react";
import Link from "next/link";
import { useEffect, useState } from "react";
import type { PipelineBatch, PipelineHealth } from "@/lib/monitoring-db";
import type { EndpointGroup } from "@/lib/topology";
import { SystemTopology } from "./system-topology";
import { EndpointDirectory } from "./endpoint-directory";

const systemTabs = [
  { id: "metrics", title: "Metrics", Icon: Activity },
  { id: "topology", title: "Topology", Icon: GitBranch },
  { id: "endpoints", title: "Endpoints", Icon: Link2 },
] as const;
export type SystemTab = typeof systemTabs[number]["id"];

const liveQuery = "il14_positions_postgres";
const historyQuery = "il14_positions";
const integer = new Intl.NumberFormat("en-US");
const bostonTime = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
});

function ageOf(timestamp: string | undefined | null, now: number) {
  return timestamp ? Math.max(0, Math.round((now - Date.parse(timestamp)) / 1000)) : null;
}

function ageLabel(seconds: number | null) {
  if (seconds === null) return "—";
  return seconds < 60 ? seconds + "s ago" : Math.floor(seconds / 60) + "m ago";
}

function duration(ms: number | null | undefined) {
  if (ms == null) return "—";
  return ms < 1000 ? ms + " ms" : (ms / 1000).toFixed(1) + " s";
}

function sum(values: (number | null)[]) {
  const known = values.filter((value): value is number => value !== null);
  return known.length ? integer.format(known.reduce((total, value) => total + value, 0)) : "—";
}

function BatchPlot({ batches, slowBatchMs, threshold, onThreshold }: {
  batches: PipelineBatch[]; slowBatchMs: number; threshold: string; onThreshold: (value: string) => void;
}) {
  const [series, setSeries] = useState<"durationMs" | "events">("durationMs");
  const chart = batches.filter((batch) => batch[series] !== null).slice(0, 48).reverse();
  const max = Math.max(1, ...chart.map((batch) => batch[series] ?? 0));
  const label = (value: number) => series === "durationMs" ? duration(value) : integer.format(value);
  const slow = batches.filter((batch) => batch.durationMs !== null && batch.durationMs > slowBatchMs);

  return <section className="monitor-panel">
    <div className="monitor-panel-head">
      <div><h2>Spark micro-batches</h2><p>Latest 48 completed samples, in completion order</p></div>
      <div className="monitor-segment" aria-label="Chart metric">
        <button type="button" aria-pressed={series === "durationMs"} onClick={() => setSeries("durationMs")}>Duration</button>
        <button type="button" aria-pressed={series === "events"} onClick={() => setSeries("events")}>Events</button>
      </div>
    </div>
    <div className="monitor-alert-controls">
      <label>Slow batch threshold <input type="number" min={1} max={600} step={1} value={threshold}
        placeholder={String(slowBatchMs / 1000)} onChange={(event) => onThreshold(event.target.value)} /> <span>s</span></label>
      <span className="monitor-state" data-tone={slow.length ? "warning" : "neutral"}>
        {slow.length > 0 && <TriangleAlert size={13} />}
        {batches.length ? `${slow.length} slow in last 15 min` : "No batches to evaluate"}
      </span>
    </div>
    {chart.length ? <>
      <div className="monitor-plot">
        <div className="monitor-axis" aria-hidden="true"><span>{label(max)}</span><span>{label(max / 2)}</span><span>0</span></div>
        <div className="monitor-bars" role="img" aria-label={series === "durationMs" ? "Processing duration per completed batch" : "Kafka events per completed batch"}>
          {chart.map((batch) => <span
            key={batch.query + batch.id + batch.at} style={{ height: Math.max(3, (batch[series] ?? 0) / max * 100) + "%" }}
            data-query={batch.query === liveQuery ? "live" : "history"}
            data-slow={batch.durationMs !== null && batch.durationMs > slowBatchMs}
            title={(batch.query === liveQuery ? "Live serving" : "Hudi history") + " · Batch " + batch.id + " · " + label(batch[series] ?? 0) + (batch.durationMs !== null && batch.durationMs > slowBatchMs ? " · Slow batch" : "")}
          />)}
        </div>
      </div>
      <div className="monitor-chart-foot">
        <span>{bostonTime.format(new Date(chart[0].at))} – {bostonTime.format(new Date(chart.at(-1)!.at))} ET</span>
        <span className="monitor-legend"><i data-query="live" /> Live serving <i data-query="history" /> Hudi history</span>
      </div>
    </> : <div className="monitor-empty"><Activity size={23} /><p>Waiting for Spark batch metrics</p></div>}
    {slow.length > 0 && <ul className="monitor-slow-list" aria-label="Recent slow batches">
      {slow.slice(0, 3).map((batch) => <li key={batch.query + batch.id + batch.at}>
        <TriangleAlert size={14} /><span>{batch.query === liveQuery ? "Live serving" : "Hudi history"} · Batch {batch.id}</span>
        <time dateTime={batch.at}>{bostonTime.format(new Date(batch.at))} ET</time><b>{duration(batch.durationMs)}</b>
      </li>)}
    </ul>}
  </section>;
}

export function SystemMonitor({ initialTab, endpoints }: { initialTab: SystemTab; endpoints: EndpointGroup[] }) {
  const [data, setData] = useState<PipelineHealth | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [threshold, setThreshold] = useState("");
  const [tab, setTab] = useState<SystemTab>(initialTab);

  useEffect(() => {
    if (tab !== "metrics") return;
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function refresh() {
      try {
        const response = await fetch("/api/monitoring", {
          cache: "no-store", signal: AbortSignal.any([controller.signal, AbortSignal.timeout(8000)]),
        });
        const payload = await response.json();
        if (controller.signal.aborted) return;
        if (!response.ok) throw new Error(payload.error);
        setData(payload);
        setError(null);
      } catch (error) {
        if (!controller.signal.aborted) setError(error instanceof Error ? error.message : "Monitoring is temporarily unavailable.");
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(refresh, 5000);
      }
    }
    void refresh();
    return () => { controller.abort(); clearTimeout(timer); };
  }, [tab]);

  const now = data ? Date.parse(data.checkedAt) : Date.now();
  const active = data?.routes.reduce((count, route) => count + route.vehicles, 0);
  const lastGps = data?.routes.map((route) => route.lastGpsAt).sort().at(-1);
  const lastKafka = data?.routes.flatMap((route) => route.lastKafkaAt ?? []).sort().at(-1);
  const batches = data?.batches ?? [];
  const live = batches.find((batch) => batch.query === liveQuery);
  const history = batches.filter((batch) => batch.query === historyQuery);
  const latestHistory = history[0];
  const hudiWrites = history.flatMap((batch) => batch.hudiCommitted === null ? [] : [Number(batch.hudiCommitted)]);
  const minute = batches.filter((batch) => batch.query === liveQuery && Date.parse(batch.at) > now - 60_000);
  const status = error ? "Connection interrupted" : data ? "VPS connected" : "Connecting";
  const thresholdSeconds = Number(threshold);
  const slowBatchMs = Number.isFinite(thresholdSeconds) && thresholdSeconds >= 1 && thresholdSeconds <= 600
    ? thresholdSeconds * 1000 : data?.slowBatchMs ?? 30_000;

  return <main className="monitor-app">
    <header className="site-header">
      <Link className="brand monitor-brand" href="/"><span className="brand-icon"><BusFront size={24} strokeWidth={2.25} /></span>
        <div className="brand-name">Boston <span>Transit</span></div></Link>
      <nav className="monitor-nav" aria-label="Workspace">
        <Link href="/">Live tracker</Link><Link href="/system" aria-current="page"><Activity size={16} /> System</Link>
        <Link href="/lakehouse"><Layers3 size={16} /> Lakehouse</Link>
      </nav>
      {tab === "metrics" && <div className="header-controls">
        <span className={"feed-badge" + (data && !error ? " feed-badge--live" : "")} role="status"><span />{status}</span>
      </div>}
    </header>

    <div className="monitor-content">
      <div className="monitor-heading">
        <div><h1>System monitoring</h1><p>Vehicle positions from Kafka through Spark to PostgreSQL and Hudi.</p></div>
        {tab === "metrics" && data && <div className="monitor-time"><Clock3 size={15} /> Checked {bostonTime.format(new Date(data.checkedAt))} ET</div>}
      </div>
      <div className="monitor-tabs" role="tablist" aria-label="System monitoring views" onKeyDown={(event) => {
        const index = systemTabs.findIndex(({ id }) => id === tab);
        const length = systemTabs.length;
        const next = event.key === "Home" ? 0 : event.key === "End" ? length - 1 :
          event.key === "ArrowLeft" ? (index + length - 1) % length : event.key === "ArrowRight" ? (index + 1) % length : null;
        if (next == null) return;
        event.preventDefault();
        setTab(systemTabs[next].id);
        document.getElementById("system-tab-" + systemTabs[next].id)?.focus();
      }}>
        {systemTabs.map(({ id, title, Icon }) => <button key={id} id={"system-tab-" + id} type="button" role="tab"
          aria-controls={"system-" + id} aria-selected={tab === id} tabIndex={tab === id ? 0 : -1} onClick={() => setTab(id)}>
          <Icon size={16} /> {title}
        </button>)}
      </div>
      <div id="system-endpoints" role="tabpanel" aria-labelledby="system-tab-endpoints" hidden={tab !== "endpoints"}>
        {tab === "endpoints" && <EndpointDirectory groups={endpoints} />}
      </div>
      <div id="system-topology" role="tabpanel" aria-labelledby="system-tab-topology" hidden={tab !== "topology"}>
        {tab === "topology" && <SystemTopology />}
      </div>
      <div id="system-metrics" role="tabpanel" aria-labelledby="system-tab-metrics" hidden={tab !== "metrics"}>
      {error && <div className="monitor-notice" role="status"><TriangleAlert size={17} /><span>{error}{data ? " Showing the last successful snapshot." : ""}</span></div>}
      {!error && data?.batches === null && <div className="monitor-notice" role="status">
        <TriangleAlert size={17} /><span>Connected to the VPS database. Spark batch metrics will appear after the exporter is deployed.</span>
      </div>}
      {!error && data?.batches && !data.diagnosticsAvailable && <div className="monitor-notice" role="status">
        <TriangleAlert size={17} /><span>The VPS exporter is connected. Commit timing and write-failure diagnostics require the updated exporter.</span>
      </div>}
      <section className="monitor-kpis" aria-label="Pipeline indicators">
        <article><span><BusFront size={16} /> Reporting vehicles</span><strong>{active ?? "—"}</strong><small>GPS report in the last 2 minutes</small></article>
        <article><span><Clock3 size={16} /> Latest GPS</span><strong>{ageLabel(ageOf(lastGps, now))}</strong><small>Newest position in PostgreSQL</small></article>
        <article><span><RadioTower size={16} /> Kafka events / min</span><strong>{sum(minute.map((batch) => batch.events))}</strong><small>Offset advances in completed live batches</small></article>
        <article><span><Timer size={16} /> Live query backlog</span><strong>{live?.backlog ?? "—"}</strong><small>Kafka offsets pending at the latest Spark sample</small></article>
        <article><span><Timer size={16} /> {data?.latency?.basis === "producer" ? "Producer → PostgreSQL" : "Kafka → PostgreSQL"}</span>
          <strong>{duration(data?.latency?.medianMs)}</strong>
          <small>{data?.latency ? `P95 ${duration(data.latency.p95Ms)} · ${data.latency.samples} committed rows / 5 min` : "Median measured after PostgreSQL commits"}</small>
        </article>
      </section>

      <div className="monitor-grid">
        <BatchPlot batches={batches} slowBatchMs={slowBatchMs} threshold={threshold} onThreshold={setThreshold} />
        <section className="monitor-panel monitor-flow">
          <div className="monitor-panel-head"><div><h2>Position pipeline</h2><p>Independent queries for the tracker and history</p></div><GitBranch size={20} /></div>
          <div className="monitor-source">
            <RadioTower size={23} />
            <div><strong>Kafka</strong><code>positions_vehicules</code></div>
            <span>{lastKafka ? ageLabel(ageOf(lastKafka, now)) : "—"}</span>
          </div>
          <div className="monitor-branches">
            <div className="monitor-branch">
              <ArrowDownRight size={16} /><div><strong>Live serving</strong><small data-tone={data?.liveState === "Failed" ? "error" : undefined}>{data?.liveState ?? "Unavailable"} · {live ? ageLabel(ageOf(live.at, now)) : "3s trigger"}</small></div>
              <span>{duration(live?.durationMs)}</span>
            </div>
            <div className="monitor-branch">
              <Layers3 size={16} /><div><strong>Hudi history</strong><small data-tone={data?.hudi.state === "Failed" ? "error" : undefined}>{data?.hudi.state ?? "Unavailable"} · {latestHistory ? ageLabel(ageOf(latestHistory.at, now)) : "10s trigger"}</small></div>
              <span>{duration(latestHistory?.hudiMs)}</span>
            </div>
          </div>
          <dl className="monitor-counts">
            <div><dt>Hudi commits</dt><dd>{sum(hudiWrites)}</dd></div>
            <div><dt>Quarantined records</dt><dd>{sum(history.map((batch) => batch.rejected))}</dd></div>
            <div><dt>Last successful write</dt><dd>{data?.hudi.lastCommitAt ? <time dateTime={data.hudi.lastCommitAt}>{bostonTime.format(new Date(data.hudi.lastCommitAt))} ET</time> : "—"}</dd></div>
            <div><dt>Failed writes</dt><dd data-tone={data?.hudi.failures ? "warning" : "neutral"}>{data?.hudi.failures ?? "—"}</dd></div>
          </dl>
          <p className="monitor-window">History query · Last 15 minutes</p>
        </section>
      </div>

      <section className="monitor-panel monitor-routes">
        <div className="monitor-panel-head">
          <div><h2>Route freshness</h2><p>Compare upstream MBTA positions with the last positions published to PostgreSQL</p></div>
          <Link className="monitor-link" href="/">Open live tracker <ArrowRight size={15} /></Link>
        </div>
        {data?.routes.length ? <div className="monitor-table-wrap"><table>
          <thead><tr><th scope="col">Route</th><th scope="col">Reporting</th><th scope="col">MBTA GPS</th><th scope="col">Published GPS</th><th scope="col">Latest Kafka</th><th scope="col">Diagnosis</th></tr></thead>
          <tbody>{data.routes.map((route) => <tr key={route.routeId}>
            <th scope="row"><span className="monitor-route-number">{route.routeId}</span></th><td>{route.vehicles}</td>
            <td>{ageLabel(ageOf(route.upstreamGpsAt, now))}</td><td>{ageLabel(ageOf(route.lastGpsAt, now))}</td><td>{ageLabel(ageOf(route.lastKafkaAt, now))}</td>
            <td><span className="monitor-state" data-active={route.diagnostic === "Reporting"} data-tone={route.diagnostic === "PostgreSQL publish failed" ? "error" : undefined}><i />{route.diagnostic}</span></td>
          </tr>)}</tbody>
        </table></div> : <div className="monitor-empty monitor-empty--short"><Database size={20} /><p>{data ? "No vehicle positions in the last day" : "Waiting for the serving database"}</p></div>}
      </section>
      </div>
    </div>
  </main>;
}
