"use client";

import {
  Activity, BarChart3, BusFront, ChevronDown, ChevronRight, Clock3, Crosshair, Database, MapPin, Pause,
  Play, Route, Scan, Search, Star, X,
} from "lucide-react";
import Link from "next/link";
import { useEffect, useMemo, useRef, useState } from "react";
import {
  delayLabel, destinationLabel, etaLabel, expiredPositionMs,
  pollSeconds, stalePositionMs, stopsFor, timeLabel, type Arrival, type BusRoute, type Direction, type DirectionFilter,
  type Point, type Stop, type TrackerSnapshot, type Vehicle,
} from "@/lib/transit";
import { RoutePerformance } from "./route-performance";
import { TransitMap } from "./transit-map";

const fleetPageSize = 50;
type TrackerView = "buses" | "stops" | "performance";

function RoutePicker({ routes, selected, onSelect, unavailable }: {
  routes: BusRoute[]; selected: string; onSelect: (id: string) => void; unavailable: boolean;
}) {
  const [open, setOpen] = useState(false);
  const [term, setTerm] = useState("");
  const root = useRef<HTMLDivElement>(null);
  const toggle = useRef<HTMLButtonElement>(null);
  const active = routes.find((route) => route.id === selected);
  const matches = routes.filter((route) =>
    `${route.number} ${route.name}`.toLowerCase().includes(term.trim().toLowerCase()));
  useEffect(() => {
    if (!open) return;
    function close(event: PointerEvent) {
      if (event.target instanceof Node && !root.current?.contains(event.target)) setOpen(false);
    }
    window.addEventListener("pointerdown", close);
    return () => window.removeEventListener("pointerdown", close);
  }, [open]);

  function choose(id: string) {
    onSelect(id);
    setOpen(false);
    setTerm("");
    toggle.current?.focus();
  }

  return <div className="route-picker" ref={root} onKeyDown={(event) => {
    if (event.key === "Escape") { setOpen(false); toggle.current?.focus(); }
  }}>
    <button ref={toggle} type="button" className="route-picker-toggle" aria-expanded={open}
      aria-controls="route-options" onClick={() => setOpen(!open)}>
      <Route size={16} /> <span>{active ? `Route ${active.number}` : "All bus routes"}</span> <ChevronDown size={16} />
    </button>
    {open && <div id="route-options" className="route-picker-menu">
      <label className="stop-search">
        <Search size={16} /><input type="search" autoFocus placeholder="Find a route or destination"
          aria-label="Find a route" value={term} onChange={(event) => setTerm(event.target.value)} />
      </label>
      <div className="route-options">
        <button type="button" aria-pressed={selected === ""} onClick={() => choose("")}>
          <Route size={16} /><strong>All bus routes</strong>
        </button>
        {matches.map((route) => <button type="button" key={route.id} aria-pressed={selected === route.id}
          onClick={() => choose(route.id)}>
          <span className="route-option-number">{route.number}</span><span>{route.name}</span>
        </button>)}
        {!matches.length && <p className="list-empty">{unavailable ? "Route catalog unavailable" : "No matching routes"}</p>}
      </div>
    </div>}
  </div>;
}

function gpsAge(observedAt: number, now: number) {
  const seconds = Math.max(0, Math.floor((now - observedAt) / 1000));
  return seconds < 60 ? `${seconds}s ago` : `${Math.floor(seconds / 60)} min ago`;
}

function ArrivalCard({ arrival, now, vehicle, route, onSelect }: {
  arrival: Arrival; now: number; vehicle: Vehicle | undefined; route?: BusRoute; onSelect: (id: string) => void;
}) {
  const delay = delayLabel(arrival.delay);
  const eta = etaLabel((arrival.expected - now) / 1000);
  const details = (
    <>
      <div className="arrival-top">
        <span className="arrival-bus"><BusFront size={17} /></span>
        <span className="arrival-name">
          <strong>{destinationLabel(arrival.direction, route)}</strong>
          {arrival.vehicleId && <span>Bus {vehicle?.label ?? arrival.vehicleId}</span>}
        </span>
        <strong className="arrival-eta">{eta}</strong>
      </div>
      <div className="arrival-bottom">
        <span>Est. <b>{timeLabel(arrival.expected, true)}</b></span>
        {arrival.scheduled !== null && <span>Sched. <b>{timeLabel(arrival.scheduled, true)}</b></span>}
        <span className={`delay-pill delay-pill--${delay.tone}`}>{delay.text}</span>
      </div>
    </>
  );
  return vehicle ? (
    <button type="button" className="arrival-card" onClick={() => onSelect(vehicle.id)} aria-label={`Select bus ${vehicle.label}, ${eta}`}>
      {details}
    </button>
  ) : <div className="arrival-card">{details}</div>;
}

function StopDetails({
  stop, arrivals, onSelectVehicle, now, vehicles, unavailable, route,
}: {
  stop: Stop; arrivals: Arrival[]; onSelectVehicle: (id: string) => void; now: number;
  vehicles: Vehicle[]; unavailable: string | null; route?: BusRoute;
}) {
  const title = stop.name.replace(" @ ", " & ");
  return (
    <>
      <div className="detail-header">
        <div className="detail-context"><MapPin size={15} /> Stop {stop.id}</div>
        <h2>{title}</h2>
      </div>
      <div className="detail-body">
        <h3>Upcoming arrivals</h3>
        {unavailable ? <div className="detail-empty" role="status">{unavailable}</div> : arrivals.length > 0 ? (
          <div className="arrival-stack">
            {arrivals.slice(0, 3).map((arrival) => (
              <ArrivalCard key={arrival.id} arrival={arrival} now={now} route={route}
                vehicle={vehicles.find((vehicle) => vehicle.id === arrival.vehicleId)} onSelect={onSelectVehicle} />
            ))}
          </div>
        ) : (
          <div className="detail-empty">No upcoming arrivals reported for this stop.</div>
        )}
      </div>
    </>
  );
}

function VehicleDetails({
  vehicle, arrivals, stops, now, following, paused, onFollow, onSelectStop, route, onOpenRoute,
}: {
  vehicle: Vehicle; arrivals: Arrival[]; stops: Stop[]; now: number; following: boolean; paused: boolean;
  onFollow: () => void; onSelectStop: (id: string) => void; route?: BusRoute; onOpenRoute?: () => void;
}) {
  const { id: vehicleId, tripId, routeId } = vehicle;
  const [fallback, setFallback] = useState<Arrival[] | null>(null);
  const [fallbackFailed, setFallbackFailed] = useState(false);
  const supplied = arrivals.filter((arrival) => arrival.tripId === tripId &&
    (!arrival.vehicleId || arrival.vehicleId === vehicleId));
  const hasSupplied = supplied.length > 0;
  useEffect(() => {
    if (hasSupplied || paused || !tripId) return;
    const controller = new AbortController();
    let timer: number;
    async function refresh() {
      try {
        const query = new URLSearchParams({ route: routeId, trip: tripId, vehicle: vehicleId });
        const response = await fetch(`/api/arrivals?${query}`, { signal: controller.signal, cache: "no-store" });
        if (!response.ok) throw new Error("Arrivals unavailable");
        const data: { arrivals: Arrival[] } = await response.json();
        if (!controller.signal.aborted) {
          setFallback(data.arrivals);
          setFallbackFailed(false);
        }
      } catch {
        if (!controller.signal.aborted) setFallbackFailed(true);
      } finally {
        if (!controller.signal.aborted) timer = window.setTimeout(refresh, 15_000);
      }
    }
    void refresh();
    return () => { controller.abort(); window.clearTimeout(timer); };
  }, [hasSupplied, paused, routeId, tripId, vehicleId]);
  const upcoming = (hasSupplied ? supplied : fallback ?? []).filter((arrival) => arrival.expected >= now).slice(0, 3);
  const delay = delayLabel(upcoming[0]?.delay ?? null);
  return (
    <>
      <div className="detail-header">
        <div className="detail-context"><BusFront size={16} /> {destinationLabel(vehicle.direction, route)}</div>
        <h2>Bus {vehicle.label}</h2>
        <div className="status-row">
          {upcoming[0]?.delay != null && <span className={`delay-pill delay-pill--${delay.tone}`}>{delay.text}</span>}
          <span>GPS updated {gpsAge(vehicle.observedAt, now)}</span>
        </div>
        <button type="button" className="follow-button" aria-pressed={following} onClick={onFollow}>
          <Crosshair size={17} /> {following ? "Stop following" : "Follow bus"}
        </button>
      </div>
      <div className="detail-body">
        {onOpenRoute && <button type="button" className="open-route-button" onClick={onOpenRoute}>Open route {route?.number ?? vehicle.routeId} <ChevronRight size={15} /></button>}
        <h3>Next arrivals <small className="arrival-time-zone">Boston time</small></h3>
        {upcoming.length > 0 ? (
          <div className="next-stops">
            {upcoming.map((arrival) => {
              const stop = stops.find(({ id }) => id === arrival.stopId);
              const name = (stop?.name ?? arrival.stopName ?? `Stop ${arrival.stopId}`).replace(" @ ", " & ");
              return <div className="next-stop" key={arrival.id}>
                <MapPin size={16} aria-hidden="true" />
                {stop ? <button type="button" className="next-stop-name" onClick={() => onSelectStop(stop.id)}>{name}</button>
                  : <span className="next-stop-name">{name}</span>}
                <strong>{etaLabel((arrival.expected - now) / 1000)}</strong>
                <dl className="next-stop-times">
                  <div><dt>Scheduled</dt><dd>{arrival.scheduled === null ? "Unavailable" : timeLabel(arrival.scheduled, true)}</dd></div>
                  <div><dt>MBTA predicted</dt><dd>{timeLabel(arrival.expected, true)}</dd></div>
                </dl>
              </div>;
            })}
          </div>
        ) : <div className="detail-empty" role="status">{fallbackFailed ? "MBTA arrival estimates are temporarily unavailable."
          : paused ? "Arrival updates are paused."
          : tripId && fallback === null ? "Loading MBTA arrival estimates…" : "No upcoming arrivals reported for this bus."}</div>}
      </div>
    </>
  );
}

export function TransitExplorer() {
  const [routes, setRoutes] = useState<BusRoute[]>([]);
  const [catalogError, setCatalogError] = useState(false);
  const [routeId, setRouteId] = useState("");
  const [directions, setDirections] = useState<Direction[]>([]);
  const [directionsError, setDirectionsError] = useState(false);
  const [fleetLimit, setFleetLimit] = useState(fleetPageSize);
  const routeById = useMemo(() => new Map(routes.map((route) => [route.id, route])), [routes]);
  const route = routeById.get(routeId);
  const overview = routeId === "";
  const [filter, setFilter] = useState<DirectionFilter>("all");
  const [view, setView] = useState<TrackerView>("buses");
  const [query, setQuery] = useState("");
  const [busQuery, setBusQuery] = useState("");
  const [pinned, setPinned] = useState<string[]>([]);
  const [pinnedOnly, setPinnedOnly] = useState(false);
  const [highlighted, setHighlighted] = useState<string | null>(null);
  const [fitPoints, setFitPoints] = useState<Point[] | null>(null);
  const [selectedStop, setSelectedStop] = useState<string | null>(null);
  const [selectedVehicle, setSelectedVehicle] = useState<string | null>(null);
  const [following, setFollowing] = useState(false);
  const [focus, setFocus] = useState<{ coordinates: Point; id: number } | null>(null);
  const [paused, setPaused] = useState(false);
  const [now, setNow] = useState<number | null>(null);
  const [snapshot, setSnapshot] = useState<TrackerSnapshot | null>(null);
  const [feedError, setFeedError] = useState(false);
  const [detailsOpen, setDetailsOpen] = useState(true);
  const stopList = useRef<HTMLUListElement>(null);
  const activeStopRow = useRef<HTMLLIElement>(null);
  const mapRegion = useRef<HTMLElement>(null);

  useEffect(() => {
    const updateClock = () => setNow(Date.now());
    updateClock();
    const interval = window.setInterval(updateClock, 1_000);
    return () => window.clearInterval(interval);
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    async function loadRoutes() {
      try {
        const response = await fetch("/api/routes", { signal: controller.signal });
        if (!response.ok) throw new Error();
        setRoutes(await response.json());
        setCatalogError(false);
      } catch {
        if (!controller.signal.aborted) setCatalogError(true);
      }
    }
    void loadRoutes();
    const interval = window.setInterval(loadRoutes, 30_000);
    return () => { controller.abort(); window.clearInterval(interval); };
  }, []);

  useEffect(() => {
    if (!routeId) return;
    const controller = new AbortController();
    async function loadDirections() {
      try {
        const query = new URLSearchParams({ route: routeId });
        const response = await fetch(`/api/routes?${query}`, { signal: controller.signal });
        if (!response.ok) throw new Error();
        const next: Direction[] = await response.json();
        if (controller.signal.aborted) return;
        setDirections((previous) => JSON.stringify(previous) === JSON.stringify(next) ? previous : next);
        setDirectionsError(false);
      } catch {
        if (!controller.signal.aborted) setDirectionsError(true);
      }
    }
    void loadDirections();
    const interval = window.setInterval(loadDirections, 60_000);
    return () => { controller.abort(); window.clearInterval(interval); };
  }, [routeId]);

  useEffect(() => {
    if (paused) return;
    const controller = new AbortController();
    let nextPoll: number;
    async function poll() {
      const startedAt = performance.now();
      try {
        const response = await fetch(routeId ? `/api/tracker?${new URLSearchParams({ route: routeId })}` : "/api/tracker", {
          cache: "no-store", signal: AbortSignal.any([controller.signal, AbortSignal.timeout(10_000)]),
        });
        if (!response.ok) throw new Error("Tracker data unavailable");
        const data: TrackerSnapshot = await response.json();
        if (controller.signal.aborted) return;
        setSnapshot(data);
        setFeedError(false);
      } catch {
        if (!controller.signal.aborted) setFeedError(true);
      } finally {
        const remaining = pollSeconds * 1_000 - (performance.now() - startedAt);
        if (!controller.signal.aborted) nextPoll = window.setTimeout(poll, Math.max(0, remaining));
      }
    }
    void poll();
    return () => {
      controller.abort();
      window.clearTimeout(nextPoll);
    };
  }, [paused, routeId]);

  const stops = useMemo(() => stopsFor(directions, filter), [directions, filter]);
  const currentTime = now ?? snapshot?.fetchedAt ?? 0;
  const vehicles = (snapshot?.vehicles ?? []).filter((vehicle) =>
    vehicle.observedAt >= currentTime - expiredPositionMs && (filter === "all" || vehicle.direction === filter));
  const upcoming = (snapshot?.arrivals ?? []).filter((arrival) =>
    arrival.expected >= currentTime && (filter === "all" || arrival.direction === filter));
  const nextByStop = new Map<string, Arrival>();
  const nextByTrip = new Map<string, Arrival>();
  for (const arrival of upcoming) {
    if (!nextByStop.has(arrival.stopId)) nextByStop.set(arrival.stopId, arrival);
    if (!nextByTrip.has(arrival.tripId)) nextByTrip.set(arrival.tripId, arrival);
  }
  const pinnedVehicles = vehicles.filter((vehicle) => pinned.includes(vehicle.id));
  const mapVehicles = pinnedOnly ? pinnedVehicles : vehicles;
  const listedVehicles = mapVehicles.filter((vehicle) =>
    [vehicle.label, vehicle.id, routeById.get(vehicle.routeId)?.number ?? vehicle.routeId].some((value) => value.toLowerCase().includes(busQuery.trim().toLowerCase()))
  ).sort((a, b) => Number(pinned.includes(b.id)) - Number(pinned.includes(a.id)) ||
    Number(routeById.has(b.routeId)) - Number(routeById.has(a.routeId)) ||
    a.label.localeCompare(b.label, undefined, { numeric: true }));
  const term = query.trim().toLowerCase();
  const visibleStops = stops.filter((stop) =>
    stop.name.toLowerCase().includes(term) || stop.name.toLowerCase().replace(" @ ", " & ").includes(term) || stop.id === term
  );
  const activeStop = stops.find((stop) => stop.id === selectedStop);
  const activeVehicle = mapVehicles.find((vehicle) => vehicle.id === selectedVehicle);
  const arrivals = activeStop ? upcoming.filter((arrival) => arrival.stopId === activeStop.id) : [];
  const freshCount = vehicles.filter((vehicle) => vehicle.observedAt >= currentTime - stalePositionMs).length;
  const feedLabel = paused ? "Updates paused" : feedError ? "Feed interrupted"
    : !snapshot ? "Connecting" : freshCount ? "Live positions" : vehicles.length ? "Positions delayed" : "No active buses";
  const arrivalsUnavailable = !snapshot ? (feedError ? "The arrival feed is temporarily unavailable." : "Loading arrival estimates…")
    : !snapshot.arrivalsAvailable ? "Arrival estimates are temporarily unavailable." : null;

  useEffect(() => {
    const list = stopList.current;
    const row = activeStopRow.current;
    if (!list || !row || window.innerWidth <= 760) return;
    const listBounds = list.getBoundingClientRect();
    const rowBounds = row.getBoundingClientRect();
    if (rowBounds.top < listBounds.top || rowBounds.bottom > listBounds.bottom) {
      list.scrollTop += rowBounds.top - listBounds.top - (list.clientHeight - row.clientHeight) / 2;
    }
  }, [selectedStop, filter, query]);

  function pointAt(coordinates: Point) {
    setFocus((previous) => ({ coordinates, id: (previous?.id ?? 0) + 1 }));
  }

  function selectStop(id: string) {
    const stop = stops.find((candidate) => candidate.id === id);
    if (!stop) return;
    setSelectedStop(id);
    setSelectedVehicle(null);
    setFollowing(false);
    setDetailsOpen(true);
    pointAt(stop.coordinates);
  }

  function selectVehicle(id: string) {
    const vehicle = mapVehicles.find((candidate) => candidate.id === id);
    if (!vehicle) return;
    if (view === "performance") setView("buses");
    setSelectedVehicle(id);
    setSelectedStop(null);
    setFollowing(false);
    setDetailsOpen(true);
    pointAt(vehicle.coordinates);
  }

  function closeDetails() {
    setSelectedStop(null);
    setSelectedVehicle(null);
    setFollowing(false);
    setFocus(null);
  }

  function changeView(next: TrackerView) {
    if (view === next) return;
    setView(next);
    closeDetails();
    if (next === "stops") setSelectedStop(stops[0]?.id ?? null);
    setDetailsOpen(true);
  }

  function pinBus(id: string) {
    const wasPinned = pinned.includes(id);
    const updated = wasPinned ? pinned.filter((item) => item !== id) : [...pinned, id];
    setPinned(updated);
    if (!updated.length) setPinnedOnly(false);
    if (wasPinned && pinnedOnly && selectedVehicle === id) closeDetails();
  }

  function revealMap() {
    if (window.matchMedia("(max-width: 760px)").matches) {
      requestAnimationFrame(() => mapRegion.current?.scrollIntoView({
        behavior: window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "instant" : "smooth",
        block: "start",
      }));
    }
  }

  function changeRoute(id: string) {
    if (routeId === id) return;
    closeDetails();
    setSnapshot(null);
    setFeedError(false);
    setDirections([]);
    setDirectionsError(false);
    setRouteId(id);
    if (!id || view !== "performance") setView("buses");
    setFilter("all");
    setQuery("");
    setBusQuery("");
    setFleetLimit(fleetPageSize);
  }

  function changeDirection(direction: DirectionFilter) {
    setFilter(direction);
    setFollowing(false);
    setSelectedVehicle(null);
    setFocus(null);
    const options = stopsFor(directions, direction);
    setSelectedStop(
      options.some((stop) => stop.id === selectedStop) ? selectedStop
        : view === "stops" ? options[0]?.id ?? null : null
    );
  }

  return (
    <main className="transit-app">
      <header className="site-header">
        <div className="brand">
          <span className="brand-icon"><BusFront size={24} strokeWidth={2.25} /></span>
          <div className="brand-name">Boston <span>Transit</span></div>
        </div>
          <div className="header-view"><Route size={17} /> <span>{view === "performance" ? "Route performance" : "Live tracker"}</span></div>
        <div className="header-controls">
          <Link className="monitor-entry" href="/system" aria-label="System monitoring"><Activity size={16} /><span>System</span></Link>
          <Link className="monitor-entry" href="/lakehouse" aria-label="Hudi Time Travel"><Database size={16} /><span>Lakehouse</span></Link>
          <div className={`feed-badge${snapshot && !paused && !feedError && freshCount ? " feed-badge--live" : ""}`} role="status"><span /> {feedLabel}</div>
          <div className="header-clock" title="Current time in Boston"><Clock3 size={15} /> <span>{now !== null ? `${timeLabel(now)} ET` : "Boston time"}</span></div>
          <button className="pause-button" type="button" aria-label={paused ? "Resume updates" : "Pause updates"} title={paused ? "Resume updates" : "Pause updates"} onClick={() => setPaused(!paused)}>
            {paused ? <Play size={16} /> : <Pause size={16} />}
          </button>
        </div>
      </header>

      <div className="workspace">
        <aside className="route-sidebar" aria-label="Route filters and live fleet">
          <div className="sidebar-top">
            <div className="route-intro">
              <div className="route-number">{route ? route.number : <BusFront size={23} />}</div>
              <div><h1>{route?.name ?? "Boston bus network"}</h1><p>{route ? `MBTA bus · Route ${route.number}` : `${routes.length || "MBTA"} bus routes`}</p></div>
            </div>
            <RoutePicker routes={routes} selected={routeId} onSelect={changeRoute} unavailable={catalogError} />
            {route && view !== "performance" && <div className="direction-control" role="group" aria-label="Direction">
              {([{ id: "all", label: "Both" }, { id: 0, label: route.destinations[0] }, { id: 1, label: route.destinations[1] }] as const).map((choice) => (
                <button type="button" key={choice.id} aria-pressed={filter === choice.id} onClick={() => changeDirection(choice.id)}>
                  {choice.label}
                </button>
              ))}
            </div>}
            {route && <div className="tracker-view" role="group" aria-label="Tracker view">
              <button type="button" aria-pressed={view === "buses"} onClick={() => changeView("buses")}><BusFront size={16} /> Buses</button>
              <button type="button" aria-pressed={view === "stops"} onClick={() => changeView("stops")}><MapPin size={16} /> Stops</button>
              <button type="button" aria-pressed={view === "performance"} onClick={() => changeView("performance")}><BarChart3 size={16} /> Performance</button>
            </div>}
            {view === "stops" ? <label className="stop-search">
              <Search size={17} aria-hidden="true" />
              <input value={query} onChange={(event) => setQuery(event.target.value)} placeholder="Search stops" aria-label="Search stops" type="search" />
              {query && <button type="button" aria-label="Clear stop search" onClick={() => setQuery("")}><X size={15} /></button>}
            </label> : <label className="stop-search">
              <Search size={17} aria-hidden="true" />
              <input value={busQuery} onChange={(event) => { setBusQuery(event.target.value); setFleetLimit(fleetPageSize); }} placeholder="Find bus by ID" aria-label="Find bus by ID" type="search" />
              {busQuery && <button type="button" aria-label="Clear bus search" onClick={() => setBusQuery("")}><X size={15} /></button>}
            </label>}
          </div>
          {view === "stops" ? <>
          <div className="stop-list-header"><h2>Stops</h2><span>{visibleStops.length} {visibleStops.length === 1 ? "stop" : "stops"}</span></div>
          <ul className="stop-list" ref={stopList}>
            {visibleStops.map((stop) => {
              const active = stop.id === selectedStop;
              const next = nextByStop.get(stop.id);
              return (
                <li key={stop.id} ref={active ? activeStopRow : undefined}>
                  <button
                    type="button" className={`stop-row${active ? " stop-row--active" : ""}`}
                    onClick={() => { selectStop(stop.id); revealMap(); }} aria-pressed={active}
                  >
                    <span className="stop-node" aria-hidden="true" />
                    <span className="stop-row-text">
                      <span>{stop.name.replace(" @ ", " & ")}</span>
                      {active && <small>Selected stop</small>}
                    </span>
                    {next && <span className="stop-eta">{etaLabel((next.expected - currentTime) / 1000)}</span>}
                    <ChevronRight className="stop-chevron" size={14} />
                  </button>
                </li>
              );
            })}
            {visibleStops.length === 0 && <li className="list-empty">{directionsError ? "Stop and route geometry are temporarily unavailable." : directions.length ? "No stops match your search." : "Loading stops…"}</li>}
          </ul>
          </> : <>
            <div className="stop-list-header fleet-header">
              <h2>Live fleet</h2>
              <div className="fleet-tools">
                <button type="button" aria-label="Show only pinned buses" aria-pressed={pinnedOnly} disabled={!pinned.length}
                  onClick={() => {
                    if (!pinnedOnly && selectedVehicle && !pinned.includes(selectedVehicle)) closeDetails();
                    setPinnedOnly(!pinnedOnly);
                  }}><Star size={15} /> {pinned.length} pinned</button>
                <button type="button" aria-label="Fit pinned buses on map" title="Fit pinned buses on map" disabled={!pinnedVehicles.length}
                  onClick={() => { if (view === "performance") setView("buses"); closeDetails(); setFitPoints(pinnedVehicles.map((vehicle) => vehicle.coordinates)); revealMap(); }}><Scan size={16} /></button>
              </div>
            </div>
            <ul className="fleet-list" aria-label="Live buses">
              {listedVehicles.slice(0, fleetLimit).map((vehicle) => {
                const busRoute = routeById.get(vehicle.routeId);
                const arrival = nextByTrip.get(vehicle.tripId);
                const nextStop = arrival && stops.find((stop) => stop.id === arrival.stopId);
                const isPinned = pinned.includes(vehicle.id);
                const isStale = currentTime - vehicle.observedAt > stalePositionMs;
                const delay = delayLabel(arrival?.delay ?? null);
                return <li className="fleet-item" key={vehicle.id} onPointerEnter={() => setHighlighted(vehicle.id)} onPointerLeave={() => setHighlighted(null)}>
                  <button type="button" className="fleet-row" aria-pressed={vehicle.id === selectedVehicle}
                    onFocus={() => setHighlighted(vehicle.id)} onBlur={() => setHighlighted(null)}
                    onClick={() => { selectVehicle(vehicle.id); revealMap(); }}>
                    <span className="fleet-icon" data-direction={vehicle.direction ?? "unknown"}><BusFront size={17} /></span>
                    <span className="fleet-name"><strong>Bus {vehicle.label}</strong><small>{overview && !busRoute ? "Route unavailable" : `${overview ? `Route ${busRoute?.number} · ` : ""}${destinationLabel(vehicle.direction, busRoute)}`}</small></span>
                    <span className={`fleet-age${isStale ? " fleet-age--stale" : ""}`} title="Time since the last GPS report">{gpsAge(vehicle.observedAt, currentTime)}</span>
                    {nextStop && <small className="fleet-next">Next · {nextStop.name.replace(" @ ", " & ")}</small>}
                    {arrival?.delay != null && <span className={`delay-pill fleet-delay delay-pill--${delay.tone}`}>{delay.text}</span>}
                  </button>
                  <button type="button" className="fleet-pin" aria-label={`Pin bus ${vehicle.label}`} aria-pressed={isPinned} onClick={() => pinBus(vehicle.id)}>
                    <Star size={16} fill={isPinned ? "currentColor" : "none"} />
                  </button>
                </li>;
              })}
              {listedVehicles.length > fleetLimit && <li><button className="fleet-more" type="button" onClick={() => setFleetLimit(fleetLimit + fleetPageSize)}>Show more buses · {listedVehicles.length - fleetLimit} remaining</button></li>}
              {!listedVehicles.length && <li className="list-empty">{!snapshot && !feedError ? "Connecting to the GPS feed…" : busQuery ? "No buses match your search." : pinnedOnly ? "No pinned buses are reporting in this direction." : "No buses are reporting in this direction."}</li>}
            </ul>
          </>}
          <div className="sidebar-footer"><Activity size={15} /><span>{freshCount} reporting · {mapVehicles.length} {view === "performance" ? "in fleet" : "on map"}</span><span className="sidebar-footer-separator" /><span>{snapshot?.source === "pipeline" ? "Project feed" : "MBTA feed"}</span></div>
        </aside>

        {view === "performance" && route ? <RoutePerformance key={routeId} route={route} /> : <section className="map-workspace" aria-label="Live bus map and arrivals" ref={mapRegion}>
          <div className="map-stage">
            <TransitMap
              directions={directions} overview={overview} cluster={overview && !pinnedOnly}
              filter={filter} stops={view === "stops" ? visibleStops : stops} vehicles={mapVehicles} now={currentTime}
              selectedStop={selectedStop} selectedVehicle={selectedVehicle}
              highlightedVehicle={highlighted} pinnedVehicles={pinned} fitPoints={fitPoints}
              followVehicle={following ? activeVehicle : undefined} focus={focus}
              onSelectStop={selectStop} onSelectVehicle={selectVehicle}
            />
            <div className="map-context">
              <MapPin size={16} />
              <div><strong>Boston, MA</strong><span>{route ? `MBTA Route ${route.number}` : `${new Set(vehicles.map((vehicle) => vehicle.routeId)).size} routes reporting`}</span></div>
            </div>
            <div className="map-legend" aria-label="Map legend">
              {route ? <>
                <span title={route.destinations[0]}><i className="legend-direction" data-direction="0" /> {route.destinations[0]}</span>
                <span title={route.destinations[1]}><i className="legend-direction" data-direction="1" /> {route.destinations[1]}</span>
                <span><i className="legend-stop" /> Stop</span>
              </> : <><span><i className="legend-direction" data-direction="0" /> Live buses</span><span>Zoom in to separate groups</span></>}
            </div>
          </div>
          {(activeStop || selectedVehicle) && (
            <aside className={`detail-panel${detailsOpen ? "" : " detail-panel--collapsed"}`} aria-label={selectedVehicle ? "Bus details" : "Stop arrivals"}>
              <button type="button" aria-label="Close details" title="Close details" className="detail-close" onClick={closeDetails}><X size={16} /></button>
              <div className="detail-sheet-toggle">
                <button type="button" onClick={() => setDetailsOpen(!detailsOpen)} aria-expanded={detailsOpen} aria-controls="detail-panel-content">
                  {detailsOpen ? (selectedVehicle ? "Bus details" : "Stop details")
                    : (selectedVehicle ? `Bus ${activeVehicle?.label ?? selectedVehicle}` : activeStop?.name.replace(" @ ", " & "))}
                  <ChevronDown size={17} />
                </button>
              </div>
              <div id="detail-panel-content">
                {activeVehicle ? (
                  <VehicleDetails key={JSON.stringify([activeVehicle.routeId, activeVehicle.tripId, activeVehicle.id])}
                    vehicle={activeVehicle} stops={stops} arrivals={upcoming} now={currentTime} following={following} paused={paused}
                    onFollow={() => setFollowing(!following)} onSelectStop={selectStop}
                    route={routeById.get(activeVehicle.routeId)}
                    onOpenRoute={overview && routeById.has(activeVehicle.routeId) ? () => changeRoute(activeVehicle.routeId) : undefined} />
                ) : activeStop ? <StopDetails stop={activeStop} arrivals={arrivals} now={currentTime}
                  vehicles={mapVehicles} route={route} unavailable={arrivalsUnavailable} onSelectVehicle={selectVehicle} />
                  : <div className="detail-body"><h3>Bus {selectedVehicle}</h3><div className="detail-empty">This bus is no longer reporting a position.</div></div>}
              </div>
            </aside>
          )}
        </section>}
      </div>
    </main>
  );
}
