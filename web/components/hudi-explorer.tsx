"use client";

import { Activity, ArrowLeftRight, BusFront, Check, ChevronDown, Database, GitCommitHorizontal, Layers3, RefreshCw, Search } from "lucide-react";
import Link from "next/link";
import { useEffect, useState } from "react";
import { formatHudiDelta, formatHudiValue, instantLabel, type HudiCommit, type HudiComparison, type HudiHistory, type HudiRow, type HudiTable } from "@/lib/hudi-history";

const labels = { verified: "Snapshot ready", expired: "Outside retention", history: "Timeline only", unavailable: "Snapshot unavailable" };
const count = new Intl.NumberFormat("en-US");
const signedCount = new Intl.NumberFormat("en-US", { signDisplay: "exceptZero" });
const loadedAt = new Intl.DateTimeFormat("en-US", { dateStyle: "medium", timeStyle: "short" });
const changeKinds = ["added", "updated", "removed"] as const;
type ChangeKind = typeof changeKinds[number];
const changeLabels: Record<ChangeKind, string> = { added: "Inserted", updated: "Updated", removed: "Deleted" };
const fieldLabel = (label: string) => label.replace(/ \((s|%)\)$/, "");
const commitLabel = (instant: string) => `${instantLabel(instant)}.${instant.slice(14) || "000"}`;

function Rows({ table, rows }: { table: HudiTable; rows: HudiRow[] }) {
  if (!rows.length) return <p className="hudi-empty">No rows in this result.</p>;
  return <div className="hudi-table-scroll" tabIndex={0} aria-label="Scrollable sample rows">
    <table><thead><tr>{table.columns.map(([key, title]) => <th key={key} scope="col">{fieldLabel(title)}</th>)}<th scope="col">Record commit</th></tr></thead>
      <tbody>{rows.map((row) => <tr key={row.key}>
        {table.columns.map(([key]) => <td key={key}>{formatHudiValue(key, row.values[key])}</td>)}
        <td><code title={row.recordCommit}>{instantLabel(row.recordCommit)}</code></td>
      </tr>)}</tbody>
    </table>
  </div>;
}

function CommitTimeline({ table, selected, onSelect }: {
  table: HudiTable; selected: string; onSelect: (commit: HudiCommit) => void;
}) {
  const [query, setQuery] = useState("");
  const [filter, setFilter] = useState("all");
  const search = query.trim().toLowerCase();
  const visible = table.commits.filter((commit) =>
    (filter === "all" || (filter === "ready" ? commit.status === "verified" : commit.status !== "verified")) &&
    [commit.instant, commitLabel(commit.instant), commit.action, labels[commit.status]].some((value) => value.toLowerCase().includes(search)));
  const ready = table.commits.filter((commit) => commit.status === "verified").length;
  const current = table.commits.find((commit) => commit.instant === selected);
  return <section className="monitor-panel hudi-timeline" aria-label="Hudi commit timeline">
    <div className="monitor-panel-head">
      <div><h2>Commit timeline</h2><p>{count.format(table.activeCommitCount)} completed writes · {ready} verified snapshots in this export</p></div>
      {current && <div className="hudi-current-commit"><small>Selected commit</small><strong>{commitLabel(current.instant)}</strong></div>}
    </div>
    <div className="hudi-timeline-tools">
      <label><Search size={16} /><span className="hudi-sr-only">Search commits</span><input type="search" value={query}
        placeholder="Search by date, instant ID, or status" onChange={(event) => setQuery(event.target.value)} /></label>
      <label><span className="hudi-sr-only">Filter commit status</span><select value={filter} onChange={(event) => setFilter(event.target.value)}>
        <option value="all">All timeline entries</option><option value="ready">Verified snapshots</option>
        <option value="history">Timeline and retention entries</option>
      </select></label>
    </div>
    {visible.length ? <ul className="hudi-commit-list" aria-label="Completed commits, newest first">
      {visible.map((commit) => <li key={commit.instant}><button type="button" aria-pressed={commit.instant === selected}
        onClick={() => onSelect(commit)}>
        <GitCommitHorizontal size={17} className="hudi-commit-icon" />
        <span className="hudi-commit-identity"><strong>{commitLabel(commit.instant)}</strong><code>{commit.instant}</code></span>
        <span className="hudi-commit-action">{commit.action}</span>
        <span className="hudi-status-pill" data-status={commit.status}>{labels[commit.status]}</span>
        <span className="hudi-commit-marker">{commit.instant === selected && <Check size={16} aria-label="Selected" />}</span>
      </button></li>)}
    </ul> : <p className="hudi-empty" role="status">No commits match your search and filter.</p>}
    <p className="hudi-note">{visible.length} of {table.commits.length} exported timeline entries · {table.timelineTimezone === "LOCAL" ? "Writer-local time" : table.timelineTimezone}
      {table.cleanerFloor && <> · Cleaner retention starts at <code title={table.cleanerFloor}>{commitLabel(table.cleanerFloor)}</code></>}</p>
  </section>;
}

function ChangeExample({ table, example, open }: { table: HudiTable; example: HudiComparison["examples"][number]; open: boolean }) {
  const fields = table.columns.filter(([field]) => example.kind !== "updated" ||
    (example.before?.[field] ?? null) !== (example.after?.[field] ?? null));
  return <details className="hudi-diff" data-kind={example.kind} open={open}>
    <summary><span className="hudi-change" data-kind={example.kind}>{changeLabels[example.kind]}</span>
      <code title={example.key}>{example.key}</code><ChevronDown size={15} /></summary>
    <div className="hudi-table-scroll" tabIndex={0} aria-label="Before and after field values">
      <table><thead><tr><th scope="col">Field</th><th scope="col">Before</th><th scope="col">After</th>
        {example.kind === "updated" && <th scope="col">Difference</th>}</tr></thead>
        <tbody>{fields.map(([field, label]) => <tr key={field}>
          <th scope="row">{fieldLabel(label)}</th>
          <td data-side={example.before ? "before" : "missing"}>{example.before ? formatHudiValue(field, example.before[field]) : "Absent"}</td>
          <td data-side={example.after ? "after" : "missing"}>{example.after ? formatHudiValue(field, example.after[field]) : "Absent"}</td>
          {example.kind === "updated" && <td>{formatHudiDelta(field, example.before?.[field], example.after?.[field]) ?? "—"}</td>}
        </tr>)}</tbody>
      </table>
    </div>
  </details>;
}

function Comparison({ table, before, after, setBefore, setAfter }: {
  table: HudiTable; before: string; after: string; setBefore: (value: string) => void; setAfter: (value: string) => void;
}) {
  const [kind, setKind] = useState<ChangeKind | "all">("all");
  const verified = table.commits.filter((commit) => commit.status === "verified");
  const result = table.comparisons.find((comparison) => comparison.before === before && comparison.after === after);
  const beforeCount = verified.find((commit) => commit.instant === before)?.total;
  const afterCount = verified.find((commit) => commit.instant === after)?.total;
  const changed = result ? result.added + result.updated + result.removed : 0;
  const examples = result?.examples.filter((item) => kind === "all" || item.kind === kind) ?? [];
  if (verified.length < 2) return <p className="hudi-empty">Two verified snapshots are needed for a comparison.</p>;
  return <>
    <div className="hudi-compare-controls">
      <label>From<select value={before} onChange={(event) => setBefore(event.target.value)}>
        {verified.filter(({ instant }) => instant < after).map(({ instant }) =>
          <option key={instant} value={instant}>{instantLabel(instant)}.{instant.slice(14) || "000"}</option>)}
      </select></label>
      <ArrowLeftRight size={19} />
      <label>To<select value={after} onChange={(event) => setAfter(event.target.value)}>
        {verified.filter(({ instant }) => instant > before).map(({ instant }) =>
          <option key={instant} value={instant}>{instantLabel(instant)}.{instant.slice(14) || "000"}</option>)}
      </select></label>
    </div>
    {result ? <>
      {beforeCount != null && afterCount != null && <dl className="hudi-volume">
        <div><dt>Before</dt><dd>{count.format(beforeCount)} rows</dd></div>
        <div><dt>After</dt><dd>{count.format(afterCount)} rows</dd></div>
        <div><dt>Net change</dt><dd>{signedCount.format(afterCount - beforeCount)} rows</dd></div>
      </dl>}
      <dl className="hudi-metrics">
        {changeKinds.map((category) => <div key={category} data-kind={category}>
          <dt>{changeLabels[category]}</dt><dd>{count.format(result[category])}</dd>
        </div>)}
      </dl>
      {changed > 0 && <div className="hudi-change-bar" aria-hidden="true">{changeKinds.map((category) =>
        <i key={category} data-kind={category} style={{ flexGrow: result[category] }} />)}</div>}
      <p className="hudi-note">Inserted and deleted describe keys present in only one snapshot. Updated counts keys whose displayed fields changed.</p>
      <div className="hudi-example-toolbar">
        <h3>Record examples</h3>
        <label><span className="hudi-sr-only">Filter change examples</span><select value={kind} onChange={(event) => setKind(event.target.value as ChangeKind | "all")}>
          <option value="all">All changes</option>{changeKinds.map((category) => <option key={category} value={category}>{changeLabels[category]} · {count.format(result[category])}</option>)}
        </select></label>
      </div>
      {examples.length ? <div className="hudi-diffs">
        {examples.map((item, index) => <ChangeExample key={before + after + item.key} table={table} example={item} open={index === 0} />)}
      </div> : <p className="hudi-empty">{kind === "all" && !changed ? "No differences in the displayed fields."
        : kind !== "all" && result[kind] === 0 ? `No ${changeLabels[kind].toLowerCase()} records in this range.` : "No examples were exported for this category."}</p>}
    </> : <p className="hudi-empty">No comparison was exported for this range.</p>}
  </>;
}

function TableExplorer({ table }: { table: HudiTable }) {
  const verified = table.commits.filter((commit) => commit.status === "verified");
  const [selected, setSelected] = useState(verified[0]?.instant ?? table.commits[0]?.instant ?? "");
  const [mode, setMode] = useState<"snapshot" | "compare" | "incremental">("snapshot");
  const [before, setBefore] = useState(verified.at(-1)?.instant ?? "");
  const [after, setAfter] = useState(verified[0]?.instant ?? "");
  const commit = table.commits.find((item) => item.instant === selected);
  const incremental = table.incremental;
  const modes = [["snapshot", "Snapshot"], ["compare", "Compare commits"], ["incremental", "Incremental query"]] as const;
  return <>
    <CommitTimeline table={table} selected={selected} onSelect={(item) => { setSelected(item.instant); setMode("snapshot"); }} />

    <section className="monitor-panel hudi-result" aria-label="Hudi query result">
      <div className="monitor-tabs hudi-tabs" aria-label="Query type">
        {modes.map(([id, name]) => <button key={id} type="button" aria-pressed={mode === id} onClick={() => setMode(id)}>{name}</button>)}
      </div>
      {mode === "snapshot" && commit && <>
        <div className="monitor-panel-head"><div><h2>{labels[commit.status]}</h2>
          <p><code title={commit.instant}>{commitLabel(commit.instant)}</code> · {commit.action}
            {commit.completed && <> · completed <code title={commit.completed}>{commitLabel(commit.completed)}</code></>}</p>
        </div>{commit.total != null && <strong>{count.format(commit.total)} rows</strong>}</div>
        {commit.status === "verified" ? <>
          <Rows table={table} rows={commit.rows ?? []} />
          <p className="hudi-note">Showing {commit.rows?.length ?? 0} sampled rows from the Spark <code>as.of.instant</code> snapshot.</p>
        </> : <p className="hudi-empty">{commit.status === "expired" ? "This instant predates the latest cleaner retention boundary. Its timeline entry remains visible."
          : commit.status === "unavailable" ? "Spark could not read the retained data files for this instant during export."
          : "This completed instant is visible in the active timeline. Its snapshot was outside the current export budget."}</p>}
      </>}
      {mode === "compare" && <Comparison table={table} before={before} after={after} setBefore={setBefore} setAfter={setAfter} />}
      {mode === "incremental" && (incremental ? <>
        <div className="monitor-panel-head"><div><h2>Hudi incremental result</h2>
          <p>Completion-time bounds <code title={incremental.start}>{commitLabel(incremental.start)}</code> → <code title={incremental.end}>{commitLabel(incremental.end)}</code></p>
        </div><strong>{count.format(incremental.total)} rows</strong></div>
        {!!incremental.byCommit?.length && <ul className="hudi-incremental-counts" aria-label="Rows by record commit">
          {incremental.byCommit.map(({ recordCommit, count: total }) => <li key={recordCommit}>
            <code title={recordCommit}>{commitLabel(recordCommit)}</code><strong>{count.format(total)}</strong>
          </li>)}
        </ul>}
        <Rows table={table} rows={incremental.rows} />
        <p className="hudi-note">Latest record values returned by Hudi’s incremental query. Snapshot comparison also identifies removed keys.</p>
      </> : <p className="hudi-empty">This export has no verified incremental result for the selected table.</p>)}
    </section>
  </>;
}

export function HudiExplorer() {
  const [bundle, setBundle] = useState<HudiHistory | null>(null);
  const [selected, setSelected] = useState("");
  const [attempt, setAttempt] = useState(0);
  const [error, setError] = useState("");
  useEffect(() => {
    const controller = new AbortController();
    fetch("/api/lakehouse", { cache: "no-store", signal: controller.signal })
      .then(async (response) => {
        const data = await response.json();
        if (!response.ok) throw new Error(data.error);
        setBundle(data);
        setError("");
      })
      .catch((cause) => { if (!controller.signal.aborted) setError(cause.message || "The Hudi export is unavailable."); });
    return () => controller.abort();
  }, [attempt]);
  const table = bundle?.tables.find((item) => item.id === selected) ?? bundle?.tables[0];
  return <main className="monitor-app">
    <header className="site-header">
      <Link className="brand monitor-brand" href="/"><span className="brand-icon"><BusFront size={24} /></span>
        <div className="brand-name">Boston <span>Transit</span></div></Link>
      <nav className="monitor-nav" aria-label="Workspace"><Link href="/">Live tracker</Link>
        <Link href="/system"><Activity size={15} /> System</Link>
        <Link href="/lakehouse" aria-current="page"><Layers3 size={15} /> Lakehouse</Link></nav>
    </header>
    <div className="monitor-content hudi-content">
      <div className="monitor-heading"><div><h1>Hudi Time Travel</h1><p>Inspect committed records, compare snapshots, and explore incremental changes.</p></div>
        <button type="button" className="monitor-entry" onClick={() => { setError(""); setAttempt(attempt + 1); }}><RefreshCw size={15} /> Reload export</button>
      </div>
      {error ? <p className="monitor-notice" role="status">{error}</p> : !table && <p className="monitor-notice" role="status">Loading Hudi history…</p>}
      {bundle && table && <>
        <section className="hudi-datasets" aria-label="Hudi tables">
          {bundle.tables.map((item) => <button type="button" key={item.id} aria-pressed={item.id === table.id} onClick={() => setSelected(item.id)}>
            <Database size={21} /><span><small>{item.layer} · {item.tableType.replaceAll("_", " ")}</small><strong>{item.name}</strong><code>{item.path}</code></span>
          </button>)}
        </section>
        <p className="hudi-export-note">Read-only Spark export · {loadedAt.format(new Date(bundle.exportedAt))}
          {bundle.route ? ` · Route ${bundle.route}` : " · All routes in the table"}</p>
        <TableExplorer key={table.id + bundle.exportedAt} table={table} />
      </>}
    </div>
  </main>;
}
