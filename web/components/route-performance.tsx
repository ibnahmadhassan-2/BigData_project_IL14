"use client";

import { Clock3, History } from "lucide-react";
import { useEffect, useState, type CSSProperties } from "react";
import type { ObservedHour, RoutePerformance as PerformanceData } from "@/lib/performance";
import type { BusRoute } from "@/lib/transit";

const serviceDate = new Intl.DateTimeFormat("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" });
const hourLabel = new Intl.DateTimeFormat("en-US", { hour: "numeric", timeZone: "America/New_York" });
const hourDetail = new Intl.DateTimeFormat("en-US", { weekday: "short", month: "short", day: "numeric",
  hour: "numeric", minute: "numeric", timeZone: "America/New_York" });
const count = new Intl.NumberFormat("en-US");

function signedMinutes(seconds: number) {
  const value = Math.abs(seconds) / 60;
  const sign = Math.round(value * 10) === 0 ? "" : seconds < 0 ? "−" : "+";
  return `${sign}${value.toFixed(1)} min`;
}

function DelayChart({ hours, selected, onSelect }: {
  hours: ObservedHour[]; selected: ObservedHour; onSelect: (hour: string) => void;
}) {
  const positive = Math.max(60, ...hours.flatMap((hour) => [hour.median, hour.p90]));
  const negative = Math.max(0, ...hours.flatMap((hour) => [-hour.median, -hour.p90]));
  const high = Math.ceil(positive / 60) * 60;
  const low = Math.ceil(negative / 60) * 60;
  const range = high + low;
  const zero = high / range * 100;
  const style = { "--zero": `${zero}%` } as CSSProperties;

  function bar(seconds: number, series: string) {
    return <span className={`delay-bar delay-bar--${series}`} style={{
      height: `${Math.abs(seconds) / range * 100}%`,
      top: `${(high - Math.max(seconds, 0)) / range * 100}%`,
    }} />;
  }

  return <div className="delay-plot" style={style}>
    <div className="delay-axis" aria-hidden="true">
      <span style={{ top: 0 }}>+{high / 60}m</span>
      <span style={{ top: `${zero}%` }}>0</span>
      {low > 0 && <span style={{ top: "100%" }}>−{low / 60}m</span>}
    </div>
    <div className="delay-chart-scroll">
      <div className="delay-chart" style={{ gridTemplateColumns: `repeat(${hours.length}, minmax(37px, 1fr))` }}>
        {hours.map((hour) => {
          const time = hourDetail.format(new Date(hour.hourStart));
          return <button className="delay-hour" type="button" key={hour.hourStart}
            title={`${time} ET · Median ${signedMinutes(hour.median)} · P90 ${signedMinutes(hour.p90)}`}
            aria-label={`${time} Eastern, median ${signedMinutes(hour.median)}, P90 ${signedMinutes(hour.p90)}, ${hour.matched} arrivals`}
            aria-pressed={hour.hourStart === selected.hourStart} onClick={() => onSelect(hour.hourStart)}>
            <span className="delay-bars">
              {bar(hour.median, "median")}
              {bar(hour.p90, "p90")}
            </span>
            <span className="delay-hour-label" aria-hidden="true">{hourLabel.format(new Date(hour.hourStart)).replace(" ", "")}</span>
          </button>;
        })}
      </div>
    </div>
  </div>;
}

export function RoutePerformance({ route }: { route: BusRoute }) {
  const [data, setData] = useState<PerformanceData | null>(null);
  const [unavailable, setUnavailable] = useState(false);
  const [day, setDay] = useState("");
  const [hourStart, setHourStart] = useState("");

  useEffect(() => {
    const abort = new AbortController();
    async function load() {
      try {
        const response = await fetch(`/api/performance?${new URLSearchParams({ route: route.id })}`, { signal: abort.signal });
        if (!response.ok) throw new Error();
        const snapshot: PerformanceData = await response.json();
        if (!abort.signal.aborted) setData(snapshot);
      } catch {
        if (!abort.signal.aborted) setUnavailable(true);
      }
    }
    void load();
    return () => abort.abort();
  }, [route.id]);

  const dates = [...new Set(data?.hours.map((hour) => hour.serviceDate))].sort().reverse();
  const selectedDay = day || dates[0];
  const hours = data?.hours.filter((hour) => hour.serviceDate === selectedDay) ?? [];
  const selectedHour = hours.find((hour) => hour.hourStart === hourStart) ??
    hours.reduce<ObservedHour | undefined>((peak, hour) => !peak || hour.matched > peak.matched ? hour : peak, undefined);
  const totals = hours.reduce((sum, hour) => ({
    matched: sum.matched + hour.matched, early: sum.early + hour.early,
    onTime: sum.onTime + hour.onTime, late: sum.late + hour.late,
  }), { matched: 0, early: 0, onTime: 0, late: 0 });
  const percent = (value: number) => totals.matched ? value / totals.matched * 100 : 0;
  const breakdown = [
    { label: "Early", key: "early", count: totals.early },
    { label: "On time", key: "on-time", count: totals.onTime },
    { label: "Late", key: "late", count: totals.late },
  ];
  const defaultTolerance = selectedHour && hours.every((hour) =>
    hour.earlyTolerance === selectedHour.earlyTolerance && hour.lateTolerance === selectedHour.lateTolerance);

  return <section className="performance-page" aria-label={`Observed performance for route ${route.number}`}>
    <header className="performance-header">
      <div>
        <span className="performance-source"><History size={16} /> Historical arrivals</span>
        <h2>Route {route.number} performance</h2>
        <p>{route.name}</p>
      </div>
      {dates.length > 0 && <label className="performance-day">
        <span>Service date</span>
        <select value={selectedDay} onChange={(event) => { setDay(event.target.value); setHourStart(""); }}>
          {dates.map((date) => <option key={date} value={date}>{serviceDate.format(new Date(date))}</option>)}
        </select>
      </label>}
    </header>

    {unavailable ? <div className="performance-empty" role="status">The observed Gold snapshot is unavailable.</div>
      : !data ? <div className="performance-empty" role="status">Loading observed arrivals…</div>
      : !selectedHour ? <div className="performance-empty" role="status">No matched arrivals for this route in the published dates.</div>
      : <>
        <div className="performance-metrics">
          <div><span>On time</span><strong className="metric-on-time">{percent(totals.onTime).toFixed(1)}%</strong><small>{count.format(totals.onTime)} arrivals</small></div>
          <div><span>Observed arrivals</span><strong>{count.format(totals.matched)}</strong><small>Matched to the timetable</small></div>
          <div><span>Early</span><strong className="metric-early">{count.format(totals.early)}</strong><small>{percent(totals.early).toFixed(1)}% of arrivals</small></div>
          <div><span>Late</span><strong className="metric-late">{count.format(totals.late)}</strong><small>{percent(totals.late).toFixed(1)}% of arrivals</small></div>
        </div>
        <div className="performance-breakdown">
          <div className="punctuality-bar" aria-hidden="true">
            {breakdown.map((segment) => <span key={segment.key} data-category={segment.key} style={{ width: `${percent(segment.count)}%` }} />)}
          </div>
          <div className="performance-footnote">
            {defaultTolerance
              ? `On time: up to ${selectedHour.earlyTolerance} s early or ${selectedHour.lateTolerance} s late.`
              : "On-time thresholds vary across the selected day."}
          </div>
        </div>
        <section className="performance-chart-card" aria-labelledby="hourly-title">
          <div className="performance-chart-heading">
            <div><h3 id="hourly-title">Observed delay by hour</h3><p>Grouped by scheduled arrival time · Boston time</p></div>
            <div className="delay-series"><span><i data-series="median" /> Median</span><span><i data-series="p90" /> P90</span></div>
          </div>
          <DelayChart hours={hours} selected={selectedHour} onSelect={setHourStart} />
          {hours.length > 7 && <p className="performance-footnote delay-scroll-hint">Scroll the chart to see more hours.</p>}
          <div className="performance-hour-detail">
            <div><Clock3 size={15} /><span>{hourDetail.format(new Date(selectedHour.hourStart))} ET</span></div>
            <span>{count.format(selectedHour.matched)} arrivals</span>
            <span>Median <strong>{signedMinutes(selectedHour.median)}</strong></span>
            <span>P90 <strong>{signedMinutes(selectedHour.p90)}</strong></span>
          </div>
        </section>
        <p className="performance-footnote">Spark Gold export refreshed <time dateTime={data.exportedAt}>{hourDetail.format(new Date(data.exportedAt))} ET</time>. Source: MBTA LAMP and archived GTFS. P90 is the delay at or below which 90% of matched arrivals in that hour fall.</p>
      </>}
  </section>;
}
