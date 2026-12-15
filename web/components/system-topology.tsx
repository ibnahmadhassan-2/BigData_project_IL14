"use client";

import {
  Activity, ArrowRight, CircleCheck, CircleHelp, Clock3, Database, GitBranch, Globe2,
  Layers3, Network, Pause, Play, RadioTower, TriangleAlert,
} from "lucide-react";
import { useEffect, useRef, useState } from "react";
import {
  graph, graphHeight, graphWidth, links, nodeHeight, nodeWidth,
  type ComponentHealth, type ComponentStatus, type TopologyEvent, type TopologySnapshot,
} from "@/lib/topology";

import { SparkCluster, TopologyStatus } from "./spark-cluster";
import { TopologyEndpoints } from "./topology-endpoints";

type Point = { x: number; y: number };
type Connection = { from: string; to: string; points: Point[] };
const nodeById = new Map<string, (typeof graph)[number]>(graph.map((node) => [node.id, node]));
const icons = { source: RadioTower, queue: Network, spark: Activity, storage: Database, app: Globe2, orchestration: Clock3 };
const bostonTime = new Intl.DateTimeFormat("en-US", {
  timeZone: "America/New_York", hour: "2-digit", minute: "2-digit", second: "2-digit", hour12: false,
});
const unknown: ComponentHealth = { status: "Unknown", detail: "No current health evidence." };
const active = (status: ComponentStatus) => status === "Active" || status === "Online";
const transitional = new Set(["mbta", "kafka", "kafka-ui", "postgres", "grafana", "minio", "airflow"]);

const connections: Connection[] = links.map(([from, to]) => {
  const a = nodeById.get(from)!;
  const b = nodeById.get(to)!;
  if (from === "refresh" && to === "postgres") {
    const right = graphWidth - 10;
    return { from, to, points: [{ x: a.x + nodeWidth / 2, y: a.y }, { x: right, y: a.y },
      { x: right, y: 37 }, { x: b.x, y: 37 }, { x: b.x, y: b.y - nodeHeight / 2 }] };
  }
  if (from === "airflow") {
    const above = b.y > a.y;
    return { from, to, points: [{ x: a.x + nodeWidth / 2, y: a.y }, { x: a.x + 100, y: a.y },
      { x: a.x + 100, y: 506 }, { x: b.x, y: 506 }, { x: b.x, y: b.y + (above ? -1 : 1) * nodeHeight / 2 }] };
  }
  const vertical = a.x === b.x;
  const direction = Math.sign(vertical ? b.y - a.y : b.x - a.x);
  const start = { x: a.x + (vertical ? 0 : direction * nodeWidth / 2), y: a.y + (vertical ? direction * nodeHeight / 2 : 0) };
  const finish = { x: b.x - (vertical ? 0 : direction * nodeWidth / 2), y: b.y - (vertical ? direction * nodeHeight / 2 : 0) };
  const midX = (start.x + finish.x) / 2;
  const points = Array.from({ length: 33 }, (_, i) => {
    const t = i / 32, p = 1 - t;
    return {
      x: p ** 3 * start.x + 3 * p ** 2 * t * midX + 3 * p * t ** 2 * midX + t ** 3 * finish.x,
      y: (p ** 3 + 3 * p ** 2 * t) * start.y + (3 * p * t ** 2 + t ** 3) * finish.y,
    };
  });
  return { from, to, points };
});

function positionOnPath(points: Point[], fraction: number) {
  const lengths = points.slice(1).map((point, i) => Math.hypot(point.x - points[i].x, point.y - points[i].y));
  let distance = fraction * lengths.reduce((sum, length) => sum + length, 0);
  for (let index = 0; index < lengths.length; index++) {
    const length = lengths[index];
    if (distance <= length && length > 0) {
      const start = points[index], finish = points[index + 1];
      return { x: start.x + (finish.x - start.x) * distance / length, y: start.y + (finish.y - start.y) * distance / length };
    }
    distance -= length;
  }
  return points[points.length - 1];
}

function FlowLines({ health, selected, paused }: {
  health: Record<string, ComponentHealth>; selected: string; paused: boolean;
}) {
  const canvas = useRef<HTMLCanvasElement>(null);
  useEffect(() => {
    const element = canvas.current;
    const ctx = element?.getContext("2d");
    if (!element || !ctx) return;
    const motion = window.matchMedia("(prefers-reduced-motion: reduce)");
    let frame = 0;
    const draw = (clock: number) => {
      const scale = Math.min(window.devicePixelRatio || 1, 2);
      const rect = element.getBoundingClientRect();
      const width = Math.round(rect.width * scale), height = Math.round(rect.height * scale);
      if (width < 1 || height < 1) return;
      if (element.width !== width || element.height !== height) {
        element.width = width;
        element.height = height;
      }
      ctx.setTransform(width / graphWidth, 0, 0, height / graphHeight, 0, 0);
      ctx.clearRect(0, 0, graphWidth, graphHeight);
      connections.forEach(({ from, to, points }, index) => {
        const fromStatus = health[from]?.status ?? "Unknown", toStatus = health[to]?.status ?? "Unknown";
        const orchestration = from === "airflow";
        const running = !orchestration && active(fromStatus) && active(toStatus);
        const broken = fromStatus === "Offline" || toStatus === "Offline";
        const focus = selected === from || selected === to;
        ctx.beginPath();
        ctx.moveTo(points[0].x, points[0].y);
        for (const point of points.slice(1)) ctx.lineTo(point.x, point.y);
        ctx.lineWidth = focus ? 2 : 1.15;
        ctx.strokeStyle = broken ? (focus ? "#a65551" : "#694047")
          : orchestration ? (focus ? "#d6b5f1" : "#83699d")
          : running ? (focus ? "#69cbbc" : "#456c73") : (focus ? "#75869b" : "#354657");
        ctx.setLineDash(running ? [] : [4, 5]);
        ctx.stroke();
        ctx.setLineDash([]);
        const end = points.at(-1)!, prior = points.at(-2)!;
        const angle = Math.atan2(end.y - prior.y, end.x - prior.x);
        ctx.beginPath();
        ctx.moveTo(end.x - Math.cos(angle) * 3, end.y - Math.sin(angle) * 3);
        for (const sign of [-1, 1]) {
          const flank = angle + sign * .45;
          ctx.lineTo(end.x - Math.cos(flank) * 10, end.y - Math.sin(flank) * 10);
          if (sign === -1) ctx.moveTo(end.x - Math.cos(angle) * 3, end.y - Math.sin(angle) * 3);
        }
        ctx.stroke();
        if (!running || paused || motion.matches) return;
        const point = positionOnPath(points, (clock / 2500 + index * .21) % 1);
        ctx.beginPath();
        ctx.arc(point.x, point.y, focus ? 3 : 2.2, 0, 2 * Math.PI);
        ctx.fillStyle = focus ? "#abf5e2" : "#75dcca";
        ctx.fill();
      });
      if (!paused && !motion.matches) frame = requestAnimationFrame(draw);
    };
    const repaint = () => { cancelAnimationFrame(frame); draw(performance.now()); };
    const observer = new ResizeObserver(repaint);
    observer.observe(element);
    motion.addEventListener("change", repaint);
    repaint();
    return () => { cancelAnimationFrame(frame); observer.disconnect(); motion.removeEventListener("change", repaint); };
  }, [health, selected, paused]);
  return <canvas className="topology-lines" ref={canvas} aria-hidden="true" />;
}

function EventList({ events, empty }: { events: TopologyEvent[]; empty: string }) {
  return events.length ? <ul>
    {events.map((event) => <li key={event.id} data-severity={event.severity}>
      <i /><span>{event.message}</span><time dateTime={event.at}>{bostonTime.format(new Date(event.at))} ET</time>
    </li>)}
  </ul> : <p className="topology-empty">{empty}</p>;
}

export function SystemTopology() {
  const [snapshot, setSnapshot] = useState<TopologySnapshot | null>(null);
  const [observedEvents, setObservedEvents] = useState<TopologyEvent[]>([]);
  const [selected, setSelected] = useState("kafka");
  const [failed, setFailed] = useState(false);
  const [paused, setPaused] = useState(false);
  const previous = useRef<TopologySnapshot | null>(null);

  useEffect(() => {
    const controller = new AbortController();
    let timer: ReturnType<typeof setTimeout>;
    async function poll() {
      try {
        const res = await fetch("/api/topology", {
          cache: "no-store", signal: AbortSignal.any([controller.signal, AbortSignal.timeout(6500)]),
        });
        if (!res.ok) throw new Error("Topology API unavailable");
        const data: TopologySnapshot = await res.json();
        if (controller.signal.aborted) return;
        const before = previous.current;
        const events: TopologyEvent[] = [];
        for (const id of transitional) {
          const old = before?.components[id];
          const current = data.components[id];
          if (!old || !current || old.status === current.status) continue;
          const name = nodeById.get(id)?.title ?? id;
          if (current.status === "Offline") events.push({
            id: id + data.checkedAt, component: id, at: data.checkedAt, message: name + " went offline", severity: "failure",
          });
          else if (old.status === "Offline" && active(current.status)) events.push({
            id: id + data.checkedAt, component: id, at: data.checkedAt, message: name + " is responding again", severity: "recovery",
          });
        }
        if (events.length) setObservedEvents((current) => [...events, ...current].slice(0, 24));
        previous.current = data;
        setSnapshot(data);
        setFailed(false);
      } catch {
        if (!controller.signal.aborted) setFailed(true);
      } finally {
        if (!controller.signal.aborted) timer = setTimeout(poll, 5000);
      }
    }
    void poll();
    return () => { controller.abort(); clearTimeout(timer); };
  }, []);

  const health = failed ? {} : snapshot?.components ?? {};
  const cluster = snapshot?.cluster?.map((node) => failed ? { ...node, ...unknown } : node) ?? null;
  const inspected = nodeById.get(selected);
  const component = health[selected] ?? unknown;
  const all = [...graph.map((node) => health[node.id] ?? unknown), ...(cluster ?? [])];
  const online = all.filter((item) => active(item.status)).length;
  const offline = all.filter((item) => item.status === "Offline").length;
  const unknownCount = all.filter((item) => item.status === "Unknown").length;
  const recovering = all.some((item) => item.status === "Recovering");
  const checkedAt = snapshot?.checkedAt ?? "";
  const events = [...observedEvents, ...(snapshot?.events ?? [])].sort((a, b) => b.at.localeCompare(a.at)).slice(0, 8);

  return <div className="topology-content">
    <div className="topology-summary">
      <div><Activity size={19} /><div><strong>{failed ? "Health feed unavailable" : !snapshot ? "Checking components" :
        offline || recovering ? "Degraded" : unknownCount ? "Partial visibility" : "Operational"}</strong>
        <small>{checkedAt ? "Checked " + bostonTime.format(new Date(checkedAt)) + " ET" : "Waiting for the first check"}</small></div></div>
      <div className="topology-counts">
        <span><CircleCheck size={14} /> <b>{online}</b> online / active</span>
        <span><TriangleAlert size={14} /> <b>{offline}</b> offline</span>
        <span><CircleHelp size={14} /> <b>{unknownCount}</b> unknown</span>
      </div>
      <button type="button" className="monitor-entry topology-pause" onClick={() => setPaused(!paused)} aria-pressed={paused}>
        {paused ? <Play size={15} /> : <Pause size={15} />} {paused ? "Resume animation" : "Pause animation"}
      </button>
    </div>
    {snapshot?.cluster && <SparkCluster snapshot={snapshot} failed={failed} paused={paused}
      formatTime={(at) => bostonTime.format(new Date(at)) + " ET"} />}
    <section className="monitor-panel topology-panel" aria-label="Connected pipeline components">
      <div className="monitor-panel-head">
        <div><h2>Pipeline topology</h2><p>Select a component to see its status. Dashed purple links show jobs Airflow schedules.</p></div>
        <GitBranch size={20} />
      </div>
      <div className="topology-scroll" tabIndex={0} aria-label="Scrollable topology diagram">
        <div className="topology-map" style={{ aspectRatio: `${graphWidth} / ${graphHeight}` }}>
          <FlowLines health={health} selected={selected} paused={paused} />
          {graph.map((node) => {
            const Icon = icons[node.kind];
            const state = health[node.id] ?? unknown;
            return <button key={node.id} type="button" className="topology-node" data-kind={node.kind} data-status={state.status}
              style={{ left: node.x / graphWidth * 100 + "%", top: node.y / graphHeight * 100 + "%",
                width: nodeWidth / graphWidth * 100 + "%", height: nodeHeight / graphHeight * 100 + "%" }}
              aria-pressed={selected === node.id} onClick={() => setSelected(node.id)}>
              <div><Icon size={16} /><strong>{node.title}</strong></div>
              <small>{node.subtitle}</small><TopologyStatus value={state.status} />
            </button>;
          })}
        </div>
      </div>
    </section>

    <div className="topology-bottom">
      <section className="monitor-panel topology-detail" aria-label="Selected component">
        <div className="monitor-panel-head"><div><h2>{inspected?.title ?? "Component details"}</h2>
          <p>{inspected?.subtitle}</p></div><TopologyStatus value={component.status} unreachable={component.unreachable} /></div>
        <p>{component.detail}</p>
        <TopologyEndpoints endpoints={snapshot?.endpoints[selected]} />
        {inspected && <div className="topology-neighbors">
          {links.filter(([from, to]) => from === selected || to === selected).map(([from, to]) => {
            const id = from === selected ? to : from;
            return <button key={from + to} type="button" onClick={() => setSelected(id)}>
              <ArrowRight size={13} /> {nodeById.get(id)?.title}
            </button>;
          })}
        </div>}
      </section>

      <section className="monitor-panel topology-activity">
        <div className="monitor-panel-head"><div><h2>Recent events</h2><p>Spark exporter and health changes observed while this tab is open</p></div><Clock3 size={17} /></div>
        <EventList events={events} empty="No failure or recovery events observed." />
      </section>
    </div>
  </div>;
}
