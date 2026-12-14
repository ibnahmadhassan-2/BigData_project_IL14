"use client";

import type { GeoJSONSource, MapLayerMouseEvent } from "maplibre-gl";
import type { FeatureCollection, Point as GeoPoint } from "geojson";
import { BusFront, LocateFixed, Minus, Plus } from "lucide-react";
import { Component, useEffect, useMemo, useRef, useState, type ReactNode } from "react";
import {
  stalePositionMs, type Direction, type DirectionFilter, type Point, type Stop, type Vehicle,
} from "@/lib/transit";
import { Map, MapMarker, MapRoute, MarkerContent, useMap } from "./mapcn";

const mapStyle = { dark: "https://tiles.openfreemap.org/styles/dark" };
const networkBounds: [Point, Point] = [[-71.32, 42.15], [-70.93, 42.53]];

type Focus = { coordinates: Point; id: number };
type TransitMapProps = {
  filter: DirectionFilter;
  directions: Direction[];
  overview: boolean;
  cluster: boolean;
  stops: Stop[];
  vehicles: Vehicle[];
  now: number;
  selectedStop: string | null;
  selectedVehicle: string | null;
  highlightedVehicle: string | null;
  pinnedVehicles: string[];
  fitPoints: Point[] | null;
  followVehicle: Vehicle | undefined;
  focus: Focus | null;
  onSelectStop: (id: string) => void;
  onSelectVehicle: (id: string) => void;
};

class MapBoundary extends Component<{ children: ReactNode }, { unavailable: boolean }> {
  state = { unavailable: false };

  static getDerivedStateFromError() {
    return { unavailable: true };
  }

  render() {
    return this.state.unavailable ? (
      <div className="map-fallback" role="status">
        <LocateFixed size={30} aria-hidden="true" />
        <strong>Map unavailable</strong>
        <span>You can still browse stops and arrivals.</span>
      </div>
    ) : this.props.children;
  }
}

function hasDesktopDetails() {
  return window.matchMedia("(min-width: 1021px)").matches;
}

function mapPadding(details: boolean) {
  return { top: 90, bottom: 74, left: 46, right: details && hasDesktopDetails() ? 384 : 46 };
}

function Camera({ focus, followVehicle, fitPoints, details, bounds }: Pick<TransitMapProps, "focus" | "followVehicle" | "fitPoints"> & { details: boolean; bounds: [Point, Point] }) {
  const { map, isLoaded } = useMap();

  useEffect(() => {
    if (!map || !isLoaded) return;
    map.fitBounds(bounds, { padding: mapPadding(false), maxZoom: 15, duration: 500 });
  }, [map, isLoaded, bounds]);

  const followLng = followVehicle?.coordinates[0];
  const followLat = followVehicle?.coordinates[1];
  useEffect(() => {
    if (!map || !isLoaded || followLng === undefined || followLat === undefined) return;
    map.easeTo({ center: [followLng, followLat], offset: [hasDesktopDetails() ? -160 : 0, 0], zoom: Math.max(13.4, map.getZoom()), duration: 700 });
  }, [map, isLoaded, followLng, followLat]);

  useEffect(() => {
    if (!map || !isLoaded || !focus) return;
    map.easeTo({ center: focus.coordinates, offset: [hasDesktopDetails() ? -160 : 0, 0], zoom: Math.max(13.6, map.getZoom()), duration: 500 });
  }, [map, isLoaded, focus]);

  useEffect(() => {
    if (!map || !isLoaded || !fitPoints?.length) return;
    const longitude = fitPoints.map(([lng]) => lng);
    const latitude = fitPoints.map(([, lat]) => lat);
    map.fitBounds([
      [Math.min(...longitude), Math.min(...latitude)],
      [Math.max(...longitude), Math.max(...latitude)],
    ], { padding: mapPadding(false), maxZoom: 15, duration: 500 });
  }, [map, isLoaded, fitPoints]);

  function fit() {
    if (map && isLoaded) map.fitBounds(bounds, { padding: mapPadding(details), duration: 420 });
  }

  return (
    <div className="map-controls" aria-label="Map controls">
      <button type="button" aria-label="Zoom in" title="Zoom in" disabled={!isLoaded} onClick={() => map?.zoomIn()}><Plus size={19} /></button>
      <button type="button" aria-label="Zoom out" title="Zoom out" disabled={!isLoaded} onClick={() => map?.zoomOut()}><Minus size={19} /></button>
      <button type="button" aria-label="Fit map" title="Fit map" disabled={!isLoaded} onClick={fit}><LocateFixed size={17} /></button>
    </div>
  );
}

const centered: Point = [0, 0];
const labelOffsets: Point[] = [centered, [0, -32], [0, 32], [-64, 0], [64, 0], [-64, -32],
  [64, -32], [-64, 32], [64, 32], [0, -64], [0, 64], [-64, -64], [64, -64], [-64, 64], [64, 64]];

function FleetMarkers({ vehicles, selectedVehicle, highlightedVehicle, pinnedVehicles, now, onSelectVehicle, overview }: Pick<
  TransitMapProps, "vehicles" | "selectedVehicle" | "highlightedVehicle" | "pinnedVehicles" | "now" | "onSelectVehicle"
> & { overview: boolean }) {
  const { map } = useMap();
  const [offsets, setOffsets] = useState<Record<string, Point>>({});

  useEffect(() => {
    if (!map) return;
    function layout() {
      if (!map) return;
      const placed: { x: number; y: number; width: number }[] = [];
      const next: Record<string, Point> = {};
      const { clientWidth, clientHeight } = map.getContainer();
      const fleet = [...vehicles].sort((a, b) => a.id.localeCompare(b.id));
      for (const vehicle of fleet) {
        const point = map.project(vehicle.coordinates);
        if (point.x < -60 || point.x > clientWidth + 60 || point.y < -60 || point.y > clientHeight + 60) continue;
        const width = Math.max(52, 31 + 7 * (vehicle.label.length + (overview ? vehicle.routeId.length + 3 : 0)));
        const offset = labelOffsets.find(([dx, dy]) => {
          const x = point.x + dx;
          const y = point.y + dy;
          return x >= width / 2 && x <= clientWidth - width / 2 && y >= 16 && y <= clientHeight - 16 &&
            placed.every((label) => Math.abs(label.x - x) >= (label.width + width) / 2 || Math.abs(label.y - y) >= 29);
        }) ?? centered;
        placed.push({ x: point.x + offset[0], y: point.y + offset[1], width });
        next[vehicle.id] = offset;
      }
      setOffsets((previous) => Object.keys(previous).length === Object.keys(next).length &&
        Object.keys(next).every((key) => previous[key] === next[key]) ? previous : next);
    }
    layout();
    map.on("move", layout);
    map.on("resize", layout);
    return () => {
      map.off("move", layout);
      map.off("resize", layout);
    };
  }, [map, vehicles, overview]);

  return vehicles.map((vehicle) => (
    <VehicleMarker
      key={vehicle.id} vehicle={vehicle} selected={selectedVehicle === vehicle.id}
      highlighted={highlightedVehicle === vehicle.id} pinned={pinnedVehicles.includes(vehicle.id)}
      stale={now - vehicle.observedAt > stalePositionMs} overview={overview} offset={offsets[vehicle.id] ?? centered}
      select={() => onSelectVehicle(vehicle.id)}
    />
  ));
}

function VehicleMarker({ vehicle, selected, highlighted, pinned, stale, overview, offset, select }: {
  vehicle: Vehicle; selected: boolean; highlighted: boolean; pinned: boolean; stale: boolean; overview: boolean; offset: Point; select: () => void;
}) {
  const [point, setPoint] = useState(vehicle.coordinates);
  const [longitude, latitude] = vehicle.coordinates;
  useEffect(() => {
    const start = point;
    const reducedMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    if (reducedMotion || Math.abs(start[0] - longitude) + Math.abs(start[1] - latitude) > 0.02) {
      setPoint([longitude, latitude]);
      return;
    }
    if (start[0] === longitude && start[1] === latitude) return;
    let frame: number;
    const begin = performance.now();
    function move(now: number) {
      const amount = Math.min(1, (now - begin) / 650);
      const eased = 1 - (1 - amount) ** 2;
      setPoint([start[0] + (longitude - start[0]) * eased, start[1] + (latitude - start[1]) * eased]);
      if (amount < 1) frame = requestAnimationFrame(move);
    }
    frame = requestAnimationFrame(move);
    return () => cancelAnimationFrame(frame);
    // The latest rendered position is the start of the next observation transition.
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [longitude, latitude]);

  return (
    <MapMarker longitude={point[0]} latitude={point[1]}>
      <MarkerContent>
        {offset !== centered && <span className="bus-leader" aria-hidden="true" style={{
          width: Math.hypot(...offset), transform: `rotate(${Math.atan2(offset[1], offset[0])}rad)`,
        }} />}
        <button
          className={`bus-marker${selected || highlighted ? " bus-marker--selected" : ""}${stale ? " bus-marker--stale" : ""}`}
          data-direction={vehicle.direction ?? "unknown"}
          type="button"
          aria-label={`Select bus ${vehicle.label}`}
          title={`Bus ${vehicle.label} · Route ${vehicle.routeId}${stale ? " · GPS delayed" : ""}`}
          style={{ translate: `${offset[0]}px ${offset[1]}px` }}
          onClick={select}
        >
          <BusFront size={14} strokeWidth={2.5} aria-hidden="true" />
          {overview ? `${vehicle.routeId} · ${vehicle.label}` : vehicle.label}
          {pinned && <span className="marker-pin" aria-hidden="true" />}
        </button>
      </MarkerContent>
    </MapMarker>
  );
}

const fleetSource = "network-vehicles";
const clusterLayer = "network-clusters";
const countLayer = "network-cluster-counts";
const pointLayer = "network-individual-buses";

function NetworkMarkers({ vehicles, now, onSelect }: { vehicles: Vehicle[]; now: number; onSelect: (id: string) => void }) {
  const { map, isLoaded } = useMap();
  const select = useRef(onSelect);
  const lastData = useRef<{ source: GeoJSONSource; signature: string } | null>(null);
  select.current = onSelect;
  const data = useMemo<FeatureCollection<GeoPoint>>(() => ({
    type: "FeatureCollection",
    features: vehicles.map((vehicle) => ({
      type: "Feature",
      geometry: { type: "Point", coordinates: vehicle.coordinates },
      properties: {
        id: vehicle.id, label: `${vehicle.routeId} · ${vehicle.label}`,
        stale: now - vehicle.observedAt > stalePositionMs,
      },
    })),
  }), [vehicles, now]);

  useEffect(() => {
    if (!map || !isLoaded) return;
    map.addSource(fleetSource, {
      type: "geojson", data: { type: "FeatureCollection", features: [] },
      cluster: true, clusterMaxZoom: 13, clusterRadius: 46,
    });
    map.addLayer({
      id: clusterLayer, type: "circle", source: fleetSource, filter: ["has", "point_count"],
      paint: { "circle-color": "#22576b", "circle-stroke-color": "#8fe4ff", "circle-stroke-width": 1,
        "circle-radius": ["step", ["get", "point_count"], 13, 15, 17, 40, 22, 100, 29] },
    });
    map.addLayer({
      id: countLayer, type: "symbol", source: fleetSource, filter: ["has", "point_count"],
      layout: { "text-field": ["get", "point_count_abbreviated"], "text-font": ["Noto Sans Regular"], "text-size": 12 },
      paint: { "text-color": "#effaff" },
    });
    map.addLayer({
      id: pointLayer, type: "circle", source: fleetSource, filter: ["!", ["has", "point_count"]],
      paint: { "circle-radius": ["interpolate", ["linear"], ["zoom"], 10, 4, 15, 7],
        "circle-color": ["case", ["get", "stale"], "#6a8091", "#8fe4ff"],
        "circle-stroke-color": "#182832", "circle-stroke-width": 1 },
    });
    const labelLayer = "network-bus-labels";
    map.addLayer({
      id: labelLayer, type: "symbol", source: fleetSource, filter: ["!", ["has", "point_count"]], minzoom: 13.5,
      layout: { "text-field": ["get", "label"], "text-font": ["Noto Sans Regular"], "text-size": 11,
        "text-anchor": "top", "text-offset": [0, 0.8] },
      paint: { "text-color": "#ddf5ff", "text-halo-color": "#14222d", "text-halo-width": 2 },
    });
    async function zoomToCluster(event: MapLayerMouseEvent) {
      const feature = event.features?.[0];
      if (feature?.geometry.type !== "Point") return;
      const source = map?.getSource<GeoJSONSource>(fleetSource);
      const [lng, lat] = feature.geometry.coordinates;
      const zoom = await source?.getClusterExpansionZoom(feature.properties.cluster_id).catch(() => undefined);
      if (zoom !== undefined && map?.getSource(fleetSource) === source) map?.easeTo({ center: [lng, lat], zoom });
    }
    function chooseVehicle(event: MapLayerMouseEvent) {
      const id = event.features?.[0]?.properties.id;
      if (typeof id === "string") select.current(id);
    }
    const pointer = () => { map.getCanvas().style.cursor = "pointer"; };
    const reset = () => { map.getCanvas().style.cursor = ""; };
    const layers = [clusterLayer, pointLayer, labelLayer];
    map.on("click", clusterLayer, zoomToCluster);
    for (const layer of [pointLayer, labelLayer]) map.on("click", layer, chooseVehicle);
    for (const layer of layers) {
      map.on("mouseenter", layer, pointer);
      map.on("mouseleave", layer, reset);
    }
    return () => {
      map.off("click", clusterLayer, zoomToCluster);
      for (const layer of [pointLayer, labelLayer]) map.off("click", layer, chooseVehicle);
      for (const layer of layers) {
        map.off("mouseenter", layer, pointer);
        map.off("mouseleave", layer, reset);
      }
      reset();
      for (const layer of [...layers, countLayer]) if (map.getLayer(layer)) map.removeLayer(layer);
      if (map.getSource(fleetSource)) map.removeSource(fleetSource);
    };
  }, [map, isLoaded]);

  useEffect(() => {
    const source = map?.getSource<GeoJSONSource>(fleetSource);
    if (!source) return;
    const signature = JSON.stringify(data);
    if (lastData.current?.source === source && lastData.current.signature === signature) return;
    source.setData(data);
    lastData.current = { source, signature };
  }, [map, isLoaded, data]);
  return null;
}

export function TransitMap(props: TransitMapProps) {
  const paths = useMemo(() => props.directions
    .filter((direction) => props.filter === "all" || direction.id === props.filter)
    .flatMap((direction) => direction.paths), [props.directions, props.filter]);
  const bounds = useMemo<[Point, Point]>(() => {
    const points = paths.flat();
    if (!points.length) return networkBounds;
    const lng = points.map(([longitude]) => longitude);
    const lat = points.map(([, latitude]) => latitude);
    return [[Math.min(...lng), Math.min(...lat)], [Math.max(...lng), Math.max(...lat)]];
  }, [paths]);
  const isIndividual = (vehicle: Vehicle) => !props.cluster || vehicle.id === props.selectedVehicle ||
    vehicle.id === props.highlightedVehicle || props.pinnedVehicles.includes(vehicle.id);

  return (
    <MapBoundary>
      <Map
        className="transit-map"
        center={[-71.099, 42.352]}
        zoom={12.8}
        theme="dark"
        styles={mapStyle}
        maxZoom={18}
        minZoom={9}
        dragRotate={false}
        touchPitch={false}
      >
        {paths.map((path, index) => (
          <MapRoute key={index} coordinates={path} color="#ff805e" width={3.5} opacity={0.84} interactive={false} />
        ))}
        {props.stops.map((stop) => (
          <MapMarker key={stop.id} longitude={stop.coordinates[0]} latitude={stop.coordinates[1]}>
            <MarkerContent>
              <button
                className={`stop-marker${props.selectedStop === stop.id ? " stop-marker--selected" : ""}`}
                type="button"
                aria-label={`Map stop ${stop.name}`}
                title={stop.name}
                onClick={() => props.onSelectStop(stop.id)}
              />
            </MarkerContent>
          </MapMarker>
        ))}
        {props.cluster && <NetworkMarkers vehicles={props.vehicles.filter((vehicle) => !isIndividual(vehicle))}
          now={props.now} onSelect={props.onSelectVehicle} />}
        <FleetMarkers overview={props.overview} vehicles={props.vehicles.filter(isIndividual)} selectedVehicle={props.selectedVehicle}
          highlightedVehicle={props.highlightedVehicle} pinnedVehicles={props.pinnedVehicles}
          now={props.now} onSelectVehicle={props.onSelectVehicle} />
        <Camera bounds={bounds} focus={props.focus} followVehicle={props.followVehicle} fitPoints={props.fitPoints}
          details={Boolean(props.selectedStop || props.selectedVehicle)} />
      </Map>
    </MapBoundary>
  );
}
