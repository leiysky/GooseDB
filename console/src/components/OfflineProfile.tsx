import { useEffect, useRef, useState } from "react";
import type { ProfileNodeDto } from "../types";
import { ProfileDag } from "./ProfileDag";

interface Bar { start: number; width: number; label: string; category: string }
interface Lane { name: string; bars: Bar[] }
interface Chart { title: string; unit: string; extent: number; lanes: Lane[] }
export interface OfflineReport {
  query_id: number;
  wall_ms: number;
  profile: ProfileNodeDto | null;
  charts: Chart[];
  dropped_intervals: number;
}

const colors: Record<string, string> = {
  compute: "#247865", spill: "#a45220", driver: "#6656a3", cpu: "#b04d29",
};
const laneHeight = 24;

function firstVisible(bars: Bar[], start: number) {
  let low = 0, high = bars.length;
  while (low < high) {
    const mid = low + Math.floor((high - low) / 2);
    if (bars[mid].start + bars[mid].width < start) low = mid + 1;
    else high = mid;
  }
  return low;
}

function ProfileChart({ chart }: { chart: Chart }) {
  const canvas = useRef<HTMLCanvasElement>(null);
  const container = useRef<HTMLDivElement>(null);
  const [pixels, setPixels] = useState(800);
  const [window, setWindow] = useState<[number, number]>([0, chart.extent]);
  const [selected, setSelected] = useState<{ lane: string; bar: Bar } | null>(null);
  const [start, end] = window;
  const duration = end - start;
  const margin = Math.min(190, Math.floor(pixels * .28));
  const plotWidth = Math.max(1, pixels - margin);
  const height = chart.lanes.length * laneHeight;

  useEffect(() => {
    if (!container.current) return;
    const observer = new ResizeObserver(([entry]) => setPixels(Math.max(1, Math.floor(entry.contentRect.width))));
    observer.observe(container.current);
    return () => observer.disconnect();
  }, []);

  useEffect(() => {
    const el = canvas.current;
    if (!el || duration <= 0) return;
    const scale = globalThis.devicePixelRatio || 1;
    el.width = Math.round(pixels * scale);
    el.height = Math.round(height * scale);
    const ctx = el.getContext("2d");
    if (!ctx) return;
    ctx.scale(scale, scale);
    ctx.font = "12px sans-serif";
    chart.lanes.forEach((lane, row) => {
      const y = row * laneHeight;
      ctx.fillStyle = "#3d4247";
      ctx.fillText(lane.name, 2, y + 16, margin - 6);
      for (let i = firstVisible(lane.bars, start); i < lane.bars.length; i++) {
        const bar = lane.bars[i];
        if (bar.start >= end) break;
        const x = margin + (Math.max(start, bar.start) - start) * plotWidth / duration;
        const width = (Math.min(end, bar.start + bar.width) - Math.max(start, bar.start)) * plotWidth / duration;
        ctx.fillStyle = colors[bar.category] || "#4788a4";
        ctx.fillRect(x, y + 2, Math.max(width, .7), laneHeight - 4);
        if (width > 65) {
          ctx.save();
          ctx.beginPath(); ctx.rect(x, y, width, laneHeight); ctx.clip();
          ctx.fillStyle = "#fff"; ctx.fillText(bar.label, x + 5, y + 16);
          ctx.restore();
        }
      }
    });
  }, [chart, duration, end, height, margin, pixels, plotWidth, start]);

  function hit(event: React.MouseEvent<HTMLCanvasElement>) {
    const rect = event.currentTarget.getBoundingClientRect();
    const x = event.clientX - rect.left;
    const lane = chart.lanes[Math.floor((event.clientY - rect.top) / laneHeight)];
    if (!lane || x < margin) return null;
    const time = start + (x - margin) * duration / plotWidth;
    const bar = lane.bars[firstVisible(lane.bars, time)];
    return bar && bar.start <= time ? { lane: lane.name, bar } : null;
  }
  function zoom(factor: number) {
    const size = Math.min(chart.extent, Math.max(duration * factor, chart.extent / 1_000_000));
    const left = Math.max(0, Math.min(chart.extent - size, start + (duration - size) / 2));
    setWindow([left, left + size]);
  }

  return <section className="offline-chart">
    <h2>{chart.title}</h2>
    {chart.extent > 0 && chart.lanes.length ? <>
      <div className="offline-tools">
        <button type="button" onClick={() => zoom(.5)}>Zoom in</button>
        <button type="button" disabled={duration >= chart.extent} onClick={() => zoom(2)}>Zoom out</button>
        <button type="button" disabled={duration >= chart.extent} onClick={() => setWindow([0, chart.extent])}>Reset</button>
        <span>{start.toLocaleString()}–{end.toLocaleString()} {chart.unit}</span>
        {duration < chart.extent && <input type="range" aria-label={`Pan ${chart.title}`} min="0" max={chart.extent - duration} step="any" value={start} onChange={(e) => {
          const left = Number(e.target.value);
          setWindow([left, left + duration]);
        }} />}
      </div>
      <div ref={container} className="offline-lanes">
        <canvas ref={canvas} style={{ width: "100%", height }} aria-label={chart.title}
          onMouseMove={(event) => setSelected(hit(event))}
          onClick={(event) => { const selected = hit(event); if (selected?.bar.width) setWindow([selected.bar.start, selected.bar.start + selected.bar.width]); }} />
      </div>
      <p className="offline-caption">{selected ? `${selected.lane} · ${selected.bar.label} · ${selected.bar.width.toLocaleString()} ${chart.unit}` : "Point to an interval for details, or click to zoom."}</p>
    </> : <p>No samples in the query window.</p>}
  </section>;
}

export function OfflineProfile({ report }: { report: OfflineReport }) {
  return <main className="offline-report">
    <h1>Query {report.query_id} profile</h1>
    <p>{report.wall_ms.toLocaleString()} ms</p>
    <h2>Operators</h2>
    <ProfileDag profile={report.profile} />
    {report.dropped_intervals > 0 && <p>{report.dropped_intervals.toLocaleString()} timeline intervals were dropped during capture.</p>}
    {report.charts.map(chart => <ProfileChart chart={chart} key={chart.title} />)}
  </main>;
}
