export type Value = string | number | boolean | null;
export type Values = Record<string, Value>;
export type HudiRow = { key: string; recordCommit: string; values: Values };
export type HudiCommit = {
  instant: string;
  completed: string | null;
  action: string;
  status: "verified" | "history" | "expired" | "unavailable";
  total?: number;
  rows?: HudiRow[];
};
export type HudiComparison = {
  before: string;
  after: string;
  added: number;
  updated: number;
  removed: number;
  examples: { key: string; kind: "added" | "updated" | "removed"; before?: Values; after?: Values }[];
};
export type HudiTable = {
  id: string;
  name: string;
  layer: string;
  path: string;
  tableType: string;
  columns: [string, string][];
  activeCommitCount: number;
  timelineTimezone: string;
  cleanerFloor: string | null;
  lastClean: string | null;
  commits: HudiCommit[];
  comparisons: HudiComparison[];
  incremental: {
    before: string; after: string; start: string; end: string; total: number; rows: HudiRow[];
    byCommit: { recordCommit: string; count: number }[];
  } | null;
};
export type HudiHistory = { version: 1; exportedAt: string; route: string | null; tables: HudiTable[] };

export function instantLabel(instant: string) {
  return `${instant.slice(0, 4)}-${instant.slice(4, 6)}-${instant.slice(6, 8)} ${instant.slice(8, 10)}:${instant.slice(10, 12)}:${instant.slice(12, 14)}`;
}

const count = new Intl.NumberFormat("en-US");
const decimal = new Intl.NumberFormat("en-US", { maximumFractionDigits: 5, useGrouping: false });
const percentage = new Intl.NumberFormat("en-US", { style: "percent", maximumFractionDigits: 1 });
const delta = new Intl.NumberFormat("en-US", { maximumFractionDigits: 3, signDisplay: "exceptZero" });
const utc = new Intl.DateTimeFormat("en-GB", {
  day: "numeric", month: "short", year: "numeric", hour: "2-digit", minute: "2-digit", second: "2-digit",
  hourCycle: "h23", timeZone: "UTC",
});
const serviceDay = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });

function duration(seconds: number) {
  const rounded = Math.round(Math.abs(seconds) * 10);
  const minutes = Math.floor(rounded / 600);
  const remainder = (rounded % 600) / 10;
  return minutes ? `${minutes}m ${String(remainder).padStart(2, "0")}s` : `${remainder}s`;
}

export function formatHudiValue(field: string, value?: Value) {
  if (value == null) return "—";
  if (typeof value === "number") {
    if (field.endsWith("_pct")) return percentage.format(value / 100);
    if (field.endsWith("delay_seconds")) return value === 0 ? "On time" : `${duration(value)} ${value < 0 ? "early" : "late"}`;
    if (field.endsWith("_seconds")) return duration(value);
    if (field.endsWith("_count")) return count.format(value);
    return decimal.format(value);
  }
  if (typeof value === "string" && (field.endsWith("_timestamp") || field.endsWith("_at") || field === "hour_start" || field === "service_date")) {
    const parsed = new Date(value);
    if (Number.isFinite(parsed.getTime())) return field === "service_date" ? serviceDay.format(parsed) : utc.format(parsed) + " UTC";
  }
  return String(value);
}

export function formatHudiDelta(field: string, before?: Value, after?: Value) {
  if (typeof before !== "number" || typeof after !== "number") return null;
  const change = after - before;
  if (field.endsWith("_pct")) return delta.format(change) + " pp";
  if (field.endsWith("_seconds")) return (change < 0 ? "−" : "+") + duration(change);
  return delta.format(change);
}
