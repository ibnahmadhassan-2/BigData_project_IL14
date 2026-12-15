"use client";

import { Activity, ArrowRight, Clock3, Cpu, Database, HardDrive, Network, Server, Terminal, Waypoints } from "lucide-react";
import { useState } from "react";
import type { ComponentHealth, ComponentStatus, TopologySnapshot } from "@/lib/topology";
import { TopologyEndpoints } from "./topology-endpoints";

const nodeWidth = 198;
const unknown = { status: "Unknown", detail: "No current health evidence." } as const;
const eventClock = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", month: "short", day: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
});
const eventTime = (at: string) => eventClock.format(new Date(at)) + " ET";

export function TopologyStatus({ value, unreachable }: { value: ComponentStatus; unreachable?: boolean }) {
  const label = unreachable ? "Unreachable" : value;
  return <span className="topology-status" data-status={label}><i />{label}</span>;
}

type DiagramNode = ComponentHealth & { id: string; title: string; subtitle: string; x: number; y: number; kind: "coordinator" | "master" | "worker" | "driver" | "app" | "sink" | "orchestration" };
type DiagramEdge = { from: DiagramNode; to: DiagramNode; kind: "coordination" | "control" | "execution" | "write" | "orchestration"; engaged: boolean };
const icons = { coordinator: Waypoints, master: Server, worker: Cpu, driver: Terminal, app: Activity, sink: Database, orchestration: Clock3 };

function Edge({ from, to, kind, engaged, selected }: DiagramEdge & { selected: string }) {
  const start = from.x + nodeWidth / 2;
  const end = to.x - nodeWidth / 2;
  const mid = (start + end) / 2;
  const path = from.x === to.x ? `M ${from.x},${from.y} V ${to.y}`
    : `M ${start},${from.y} C ${mid},${from.y} ${mid},${to.y} ${end},${to.y}`;
  return <g data-kind={kind} data-engaged={engaged} data-selected={selected === from.id || selected === to.id}>
    <path d={path} className="spark-edge-base" />
    {engaged && <path d={path} className="spark-edge-flow" />}
  </g>;
}

const allocations = (used: number | null | undefined, total: number | null | undefined, unit = "") =>
  used == null ? "Unavailable" : `${used}${total == null ? "" : " / " + total}${unit}`;

export function SparkCluster({ snapshot, failed, paused, formatTime }: {
  snapshot: TopologySnapshot; failed: boolean; paused: boolean; formatTime: (timestamp: string) => string;
}) {
  const [selected, setSelected] = useState("positions-app");
  const members = snapshot.cluster ?? [];
  const coordinator = members.find((node) => node.role === "ZooKeeper");
  const driver = members.find((node) => node.role === "Driver");
  const masters = members.filter((node) => node.role === "Master");
  const workers = members.filter((node) => node.role === "Worker");
  const elected = failed ? [] : masters.filter((node) => node.status === "Active");
  const leader = elected.length === 1 ? elected[0] : undefined;
  const standby = failed ? [] : masters.filter((node) => node.status === "Standby");
  const onlineWorkers = failed ? [] : workers.filter((node) => node.status === "Online");
  const recovering = !failed && masters.some((node) => node.status === "Recovering");
  const workerLoss = !failed && workers.some((node) => node.status === "Offline");
  const masterAppId = failed ? null : snapshot.applicationId;
  const driverAppId = !failed && driver?.status === "Online" ? driver.applicationIds[0] : undefined;
  const appId = masterAppId ?? driverAppId;
  const failover = snapshot.failover;
  const highlighting = !failed && failover && Date.parse(snapshot.checkedAt) - Date.parse(failover.at) < 120_000;
  const streamingHeight = 72 + 92 * Math.max(2, masters.length, workers.length);
  const height = streamingHeight + 180;
  const headings = coordinator ? ["Coordination", "Masters", "Workers", "Application", "Outputs"] : ["Masters", "Workers", "Application", "Outputs"];
  const width = coordinator ? 1184 : 944;
  const column = (index: number) => 112 + 238 * (index + (coordinator ? 1 : 0));
  const center = (streamingHeight + 32) / 2;
  const row = (index: number, count: number) => center + (index - (count - 1) / 2) * 92;
  const coordinatorNode: DiagramNode | null = coordinator ? {
    ...coordinator, ...(failed ? unknown : {}), unreachable: !failed && coordinator.unreachable,
    title: coordinator.name, subtitle: coordinator.address ?? "Client endpoint unavailable",
    kind: "coordinator", x: column(-1), y: center,
  } : null;
  const masterNodes = masters.map((node, index): DiagramNode => ({
    ...node, ...(failed ? unknown : {}), unreachable: !failed && node.unreachable,
    title: node.name + " Master", subtitle: node.address ?? node.uiAddress ?? "Address unavailable",
    kind: "master", x: column(0), y: row(index, masters.length),
  }));
  const workerNodes = workers.map((node, index): DiagramNode => ({
    ...node, ...(failed ? unknown : {}), unreachable: !failed && node.unreachable,
    title: node.name + " Worker",
    subtitle: !failed && node.resources?.usedCores != null ? `${allocations(node.resources.usedCores, node.resources.cores)} cores` : "Executor host",
    kind: "worker", x: column(1), y: row(index, workers.length),
  }));
  const driverDiagramNode: DiagramNode | null = driver ? {
    ...driver, ...(failed ? unknown : {}), unreachable: !failed && driver.unreachable,
    title: driver.name, subtitle: driver.uiAddress ?? "UI address unavailable",
    kind: "driver", x: column(2), y: row(0, 2),
  } : null;
  const application: DiagramNode = {
    id: "positions-app", title: "Live positions", subtitle: appId ?? "Awaiting application report",
    status: appId ? "Active" : "Unknown", detail: masterAppId ? "The active Master lists this streaming application."
      : driverAppId ? "The driver reports this application while no active Master report is available." : "No live application ID has been verified.",
    kind: "app", x: column(2), y: driver ? row(1, 2) : center,
  };
  const sinks = (["postgres", "hudi"] as const).map((sink, index): DiagramNode => ({
    ...(failed ? unknown : snapshot.components[sink === "postgres" ? "postgres" : "silver"] ?? unknown),
    id: "cluster-" + sink, title: index === 0 ? "PostgreSQL" : "Hudi Silver",
    subtitle: !failed && snapshot.writes[sink] ? formatTime(snapshot.writes[sink]) : "Write time unavailable",
    kind: "sink", x: column(3), y: sink === "postgres" ? row(driver ? 1 : 0, driver ? 2 : 1) : streamingHeight + 40,
  }));
  const history: DiagramNode = {
    ...(failed ? unknown : snapshot.components.history ?? unknown),
    id: "history", title: "GPS history query", subtitle: "Kafka → Hudi",
    kind: "app", x: column(2), y: streamingHeight + 40,
  };
  const airflow: DiagramNode = {
    ...(failed ? unknown : snapshot.components.airflow ?? unknown),
    id: "airflow", title: "Apache Airflow", subtitle: "Scheduled batch jobs",
    kind: "orchestration", x: column(2), y: streamingHeight + 130,
  };
  const batchRuntime: DiagramNode = {
    ...(failed ? unknown : snapshot.components["batch-runtime"] ?? unknown),
    id: "batch-runtime", title: "Batch Spark runtime", subtitle: "Separate from live stream",
    kind: "driver", x: column(3), y: airflow.y,
  };
  const nodes = [...(coordinatorNode ? [coordinatorNode] : []), ...masterNodes, ...workerNodes,
    ...(driverDiagramNode ? [driverDiagramNode] : []), application, history, ...sinks, airflow, batchRuntime];
  const edges: DiagramEdge[] = [
    { from: airflow, to: batchRuntime, kind: "orchestration", engaged: false },
    ...(coordinatorNode ? masterNodes.map((to): DiagramEdge => ({
      from: coordinatorNode, to, kind: "coordination",
      engaged: coordinatorNode.status === "Online" && ["Active", "Standby", "Recovering"].includes(to.status),
    })) : []),
    ...masterNodes.flatMap((from) => workerNodes.map((to): DiagramEdge => ({
      from, to, kind: "control",
      engaged: from.id === leader?.id && to.status === "Online" && workers.find((worker) => worker.id === to.id)?.registeredMasterId === from.id,
    }))),
    ...workerNodes.map((from, index): DiagramEdge => ({
      from, to: driverDiagramNode ?? application, kind: "execution",
      engaged: Boolean(appId && (!driver || driverAppId === appId) && from.status === "Online" && workers[index].applicationIds.includes(appId)),
    })),
    ...(driverDiagramNode ? [{ from: driverDiagramNode, to: application, kind: "execution" as const,
      engaged: Boolean(driverAppId && driverAppId === appId) }] : []),
    ...sinks.map((to, index): DiagramEdge => {
      const write = snapshot.writes[index === 0 ? "postgres" : "hudi"];
      const recent = write && Date.parse(snapshot.checkedAt) - Date.parse(write) < 120_000;
      const source = index === 0 ? application : history;
      return { from: source, to, kind: "write", engaged: Boolean(recent && source.status === "Active" && (to.status === "Active" || to.status === "Online")) };
    }),
  ];
  const selectedNode = nodes.find((node) => node.id === selected) ?? application;
  const member = members.find((node) => node.id === selectedNode.id);
  const registeredMaster = masters.find((node) => node.id === member?.registeredMasterId);
  const endpointKey = selectedNode.id === "cluster-postgres" ? "postgres"
    : selectedNode.id === "cluster-hudi" ? "silver" : selectedNode.id;
  function sinkTime(sink: "postgres" | "hudi") {
    const at = !failed && snapshot.writes[sink];
    return at ? <><time dateTime={at} title={eventTime(at)}>{formatTime(at)}</time>
      {failover && Date.parse(at) > Date.parse(failover.at) && <small>Write confirmed after takeover</small>}</>
      : !failed && snapshot.components.postgres?.status === "Online" ? "No recent confirmation" : "Database feed unavailable";
  }
  const continuity = !failover?.afterApplication || !failover.beforeApplication ? "Application continuity unconfirmed"
    : failover.afterApplication === failover.beforeApplication ? "Same application continued" : "Application ID changed";

  return <section className="monitor-panel spark-cluster" aria-label="Spark cluster">
    <div className="monitor-panel-head"><div><h2>Spark cluster</h2><p>Standalone streaming and Airflow batch orchestration</p></div><Network size={20} /></div>
    <dl className="spark-overview">
      <div><dt>Active Master</dt><dd data-tone={leader ? "active" : undefined}>{leader?.name ?? (elected.length > 1 ? "Conflicting reports" : "Awaiting election")}</dd></div>
      <div><dt>Standby Master</dt><dd>{standby.map((node) => node.name).join(", ") || "Unavailable"}</dd></div>
      <div><dt>Workers online</dt><dd>{failed ? "Unavailable" : `${onlineWorkers.length} / ${workers.length}`}</dd></div>
      <div><dt>Latest failover</dt><dd>{recovering ? "Election recovery" :
        failover ? `${failover.from.name} → ${failover.to.name}` : "None observed"}</dd>
        {!recovering && failover && <time dateTime={failover.at}>{eventTime(failover.at)}</time>}</div>
    </dl>

    <div className="spark-diagram-scroll" tabIndex={0} aria-label="Spark cluster topology">
      <div className="spark-diagram" style={{ aspectRatio: `${width} / ${height}`, minWidth: coordinator ? 1010 : 810 }} data-paused={paused}>
        {headings.map((label, index) =>
          <span key={label} className="spark-column" style={{ left: `${(112 + index * 238) / width * 100}%` }}>{label}</span>)}
        <svg aria-hidden="true" className="spark-connections" viewBox={`0 0 ${width} ${height}`}>
          {edges.map((edge) => <Edge key={edge.from.id + "|" + edge.to.id} {...edge} selected={selectedNode.id} />)}
        </svg>
        {nodes.map((node) => {
          const Icon = icons[node.kind];
          const survivingWorker = node.kind === "worker" && node.status === "Online" &&
            (workerLoss || (highlighting && failover.survivingWorkers?.includes(node.id)));
          const highlight = survivingWorker || (highlighting && [failover.from.id, failover.to.id].includes(node.id));
          return <button type="button" className="spark-node" key={node.id}
            aria-pressed={node.id === selectedNode.id} aria-label={node.title + ", " + (node.unreachable ? "Unreachable" : node.status)}
            onClick={() => setSelected(node.id)} data-kind={node.kind} data-highlight={Boolean(highlight)}
            data-status={node.unreachable ? "Unreachable" : node.status}
            style={{ width: `${nodeWidth / width * 100}%`, left: `${node.x / width * 100}%`, top: `${node.y / height * 100}%` }}>
            <Icon size={18} /><span><strong>{node.title}</strong><small title={node.subtitle}>{node.subtitle}</small>
              <TopologyStatus value={node.status} unreachable={node.unreachable} /></span>
          </button>;
        })}
      </div>
    </div>
    <div className="spark-legend" aria-label="Diagram legend">
      {coordinator && <span data-kind="coordination"><i />Master election</span>}
      <span data-kind="control"><i />Control</span><span data-kind="execution"><i />Executor assignment</span>
      <span data-kind="write"><i />Writes</span><span data-kind="orchestration"><i />Batch orchestration</span>
      <small>Animations illustrate reported connections.</small>
    </div>

    <dl className="spark-continuity">
      <div><dt>Running application ID</dt><dd>{appId ?? "Awaiting application report"}
        {driverAppId && !masterAppId && <small>Reported by the driver</small>}</dd></div>
      <div><dt>Last PostgreSQL publish</dt><dd>{sinkTime("postgres")}</dd></div>
      <div><dt>Last Hudi Silver commit</dt><dd>{sinkTime("hudi")}</dd></div>
    </dl>
    {failover && <div className="spark-failover" data-recent={Boolean(highlighting)} role="status">
      <ArrowRight size={17} /><strong>{failover.from.name} → {failover.to.name}</strong><span>{continuity}</span>
    </div>}

    <div className="spark-inspection">
      <section aria-label="Selected Spark component">
        <div className="spark-inspection-heading"><h3>{selectedNode.title}</h3>
          <TopologyStatus value={selectedNode.status} unreachable={selectedNode.unreachable} /></div>
        <p>{selectedNode.detail}</p>
        {member?.role === "Worker" && <dl className="spark-node-detail">
            <div><dt><Server size={13} /> Registered Master</dt><dd>{failed ? "Unavailable" : registeredMaster?.name ?? member.registeredMaster ?? "Unconfirmed"}</dd></div>
            <div><dt><Cpu size={13} /> Allocated cores</dt><dd>{failed ? "Unavailable" : allocations(member.resources?.usedCores, member.resources?.cores)}</dd></div>
            <div><dt><HardDrive size={13} /> Allocated memory</dt><dd>{failed ? "Unavailable" : allocations(member.resources?.usedMemoryMiB, member.resources?.memoryMiB, " MiB")}</dd></div>
        </dl>}
        <TopologyEndpoints endpoints={snapshot.endpoints[endpointKey]} />
      </section>
      <section aria-label="Spark event timeline">
        <div className="spark-inspection-heading"><h3>Cluster timeline</h3><Clock3 size={16} /></div>
        {!snapshot.clusterHistoryAvailable && <p>History storage is unavailable.</p>}
        {snapshot.clusterEvents.length ? <ol className="spark-timeline">
          {snapshot.clusterEvents.slice(0, 12).map((event) => <li key={event.id} data-severity={event.severity}>
            <button type="button" onClick={() => setSelected(event.component)} disabled={!nodes.some((node) => node.id === event.component)}>{event.message}</button>
            <time dateTime={event.at}>{eventTime(event.at)}</time>
          </li>)}
        </ol> : <p>No cluster transitions observed.</p>}
      </section>
    </div>
  </section>;
}
