import html
import json
from datetime import datetime, timezone, timedelta
from pathlib import Path
import sys
import polars as pl

sys.path.append(str(Path(__file__).resolve().parent.parent))
import config

VN_TZ = timezone(timedelta(hours=7))


def _load_json(path: Path) -> dict | None:
    if path.exists():
        return json.loads(path.read_text(encoding="utf-8"))
    return None


def _load_csv_rows(path: Path, limit: int = 12) -> tuple[list[str], list[dict]]:
    if not path.exists():
        return [], []
    df = pl.read_csv(path)
    return df.columns, df.head(limit).to_dicts()


def _render_table(cols: list[str], rows: list[dict], empty_msg: str = "Chưa có dữ liệu") -> str:
    if not rows:
        return f"<p class='muted'>{html.escape(empty_msg)}</p>"
    th = "".join(f"<th>{html.escape(str(c))}</th>" for c in cols)
    body_rows = []
    for r in rows:
        tds = []
        for c in cols:
            v = r.get(c)
            if isinstance(v, float):
                txt = f"{v:.4f}"
            elif v is None:
                txt = "NULL"
            else:
                txt = str(v)
                if len(txt) > 120:
                    txt = txt[:117] + "..."
            tds.append(f"<td>{html.escape(txt)}</td>")
        body_rows.append(f"<tr>{''.join(tds)}</tr>")
    return f"<div class='table-wrap'><table><thead><tr>{th}</tr></thead><tbody>{''.join(body_rows)}</tbody></table></div>"


def generate_pipeline_dashboard(out_html: Path = config.OUTPUTS_DIR / "pipeline_dashboard.html") -> Path:
    e01_ov = _load_json(config.E01_OUTPUT_DIR / "oracle_overview.json")
    e02_sum = _load_json(config.E02_OUTPUT_DIR / "e02_summary.json")
    e03_sum = _load_json(config.E03_OUTPUT_DIR / "e03_summary.json")
    e04_sum = _load_json(config.E04_OUTPUT_DIR / "e04_summary.json")
    e05_sum = _load_json(config.E05_OUTPUT_DIR / "e05_summary.json")
    e06_sum = _load_json(config.E06_OUTPUT_DIR / "e06_summary.json")

    mart_cols, mart_rows = _load_csv_rows(config.E03_OUTPUT_DIR / "gold_mart_aspect_window.csv", limit=15)
    ev_cols, ev_rows = _load_csv_rows(config.E03_OUTPUT_DIR / "gold_product_issue_evidence.csv", limit=10)
    mon_cols, mon_rows = _load_csv_rows(config.E05_OUTPUT_DIR / "e05_complaint_monitor.csv", limit=12)
    bench_cols, bench_rows = _load_csv_rows(config.E06_OUTPUT_DIR / "e06_benchmark_summary.csv", limit=10)

    def badge(ok: bool) -> str:
        return "<span class='badge ok'>READY</span>" if ok else "<span class='badge warn'>PENDING</span>"

    # Dữ liệu cho Chart.js (E06 + E03 Aspect Negative Rate)
    e06_results = (e06_sum or {}).get("results", [])
    e06_labels = json.dumps([f"{r['n_reviews']:,}" for r in e06_results])
    e06_polars = json.dumps([r["polars_sec"] for r in e06_results])
    e06_spark = json.dumps([r["spark_compute_sec"] for r in e06_results])

    e03_chart_labels = json.dumps([f"{r['product_key'].split(':')[-1]} | {r['aspect_id']}" for r in mart_rows[:8]])
    e03_chart_neg = json.dumps([round((r.get("negative_rate") or 0) * 100, 1) for r in mart_rows[:8]])

    e01_data = (e01_ov or {}).get("data", {})
    e02_counts = (e02_sum or {}).get("counts", {})
    e03_counts = (e03_sum or {}).get("row_counts", {})
    e06_machine = (e06_sum or {}).get("machine", {})

    html_doc = f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>Anker Seller Intelligence — Data Engineering (E01–E06) Visual Report</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <style>
    :root {{ --bg:#0f172a; --card:#1e293b; --border:#334155; --text:#e2e8f0; --muted:#94a3b8; --accent:#38bdf8; --ok:#22c55e; --warn:#f59e0b; }}
    body {{ margin:0; font-family:system-ui,-apple-system,Segoe UI,Roboto,sans-serif; background:var(--bg); color:var(--text); line-height:1.5; }}
    .wrap {{ max-width:1280px; margin:0 auto; padding:24px; }}
    h1 {{ margin:0 0 6px; font-size:24px; }}
    h2 {{ margin:0 0 12px; font-size:17px; color:var(--accent); }}
    .muted {{ color:var(--muted); font-size:13px; }}
    .flow {{ display:grid; grid-template-columns:repeat(6,1fr); gap:10px; margin:20px 0; }}
    .step {{ background:var(--card); border:1px solid var(--border); border-radius:10px; padding:12px; position:relative; }}
    .step h3 {{ margin:0 0 4px; font-size:14px; }}
    .badge {{ display:inline-block; padding:2px 8px; border-radius:999px; font-size:11px; font-weight:600; }}
    .badge.ok {{ background:rgba(34,197,94,.2); color:#4ade80; }}
    .badge.warn {{ background:rgba(245,158,11,.2); color:#fbbf24; }}
    .grid-2 {{ display:grid; grid-template-columns:1fr 1fr; gap:16px; margin-bottom:16px; }}
    .card {{ background:var(--card); border:1px solid var(--border); border-radius:12px; padding:16px; margin-bottom:16px; }}
    .kpi-row {{ display:grid; grid-template-columns:repeat(4,1fr); gap:12px; margin-top:10px; }}
    .kpi {{ background:#0b1220; border:1px solid var(--border); border-radius:8px; padding:10px; }}
    .kpi .val {{ font-size:20px; font-weight:700; color:#f8fafc; }}
    .kpi .lbl {{ font-size:12px; color:var(--muted); }}
    .table-wrap {{ overflow-x:auto; }}
    table {{ width:100%; border-collapse:collapse; font-size:12.5px; }}
    th, td {{ padding:8px 10px; border-bottom:1px solid var(--border); text-align:left; }}
    th {{ background:#0b1220; color:#cbd5e1; white-space:nowrap; }}
    pre {{ background:#0b1220; padding:12px; border-radius:8px; overflow-x:auto; font-size:12.5px; white-space:pre-wrap; }}
    @media (max-width: 960px) {{ .flow, .grid-2, .kpi-row {{ grid-template-columns:1fr; }} }}
  </style>
</head>
<body>
<div class="wrap">
  <h1>Anker Seller Intelligence — Tổng quan 6 Job Data Engineering (E01–E06)</h1>
  <p class="muted">Sinh tự động lúc: {datetime.now(VN_TZ).isoformat(timespec="seconds")} | Role 2 (PySpark · Polars · Parquet · PostgreSQL)</p>

  <div class="flow">
    <div class="step"><h3>E01 · Polars Oracle</h3>{badge(e01_ov is not None)}<p class="muted">Reviews: {e01_data.get('review_count', '-')} | Coverage: {round((e01_data.get('predicted_coverage') or 0)*100, 1)}%</p></div>
    <div class="step"><h3>E02 · Bronze→Silver</h3>{badge(e02_sum is not None)}<p class="muted">Bronze: {e02_counts.get('bronze_reviews', '-')} → Silver: {e02_counts.get('silver_reviews_current', '-')}</p></div>
    <div class="step"><h3>E03 · Spark SQL Gold</h3>{badge(e03_sum is not None)}<p class="muted">Mart: {e03_counts.get('gold_mart_aspect_window', '-')} | Issues: {e03_counts.get('gold_product_issue_evidence', '-')}</p></div>
    <div class="step"><h3>E04 · PG Publish</h3>{badge(e04_sum is not None)}<p class="muted">Rows: {(e04_sum or {}).get('rows_written', '-')} | Mode: {(e04_sum or {}).get('mode', 'psycopg/JDBC')}</p></div>
    <div class="step"><h3>E05 · Monitor/Alert</h3>{badge(e05_sum is not None)}<p class="muted">Tracked: {(e05_sum or {}).get('rows', '-')} | Alerts: {(e05_sum or {}).get('alerts_active', '-')}</p></div>
    <div class="step"><h3>E06 · Benchmark</h3>{badge(e06_sum is not None)}<p class="muted">Scales: {len(e06_results)} | Parity: {'100%' if all(r.get('parity_ok') for r in e06_results) and e06_results else '-'}</p></div>
  </div>

  <div class="grid-2">
    <div class="card">
      <h2>E03 · Tỷ lệ phàn nàn theo Sản phẩm & Aspect (%)</h2>
      <canvas id="chartE03" height="140"></canvas>
    </div>
    <div class="card">
      <h2>E06 · Benchmark Runtime: Polars vs PySpark (giây)</h2>
      <canvas id="chartE06" height="140"></canvas>
    </div>
  </div>

  <div class="card">
    <h2>E03 · Gold Mart Aspect Window (Nguồn số liệu chính thức cho Web API)</h2>
    {_render_table(mart_cols, mart_rows)}
  </div>

  <div class="card">
    <h2>E03 · Vấn đề sản phẩm kèm bình luận gốc của khách hàng (Title + Text + Evidence)</h2>
    {_render_table(ev_cols, ev_rows)}
  </div>

  <div class="card">
    <h2>E05 · Complaint Monitor (Chống báo giả khi thiếu mẫu / thiếu baseline)</h2>
    {_render_table(mon_cols, mon_rows)}
  </div>

  <div class="card">
    <h2>E06 · Bảng Benchmark Spark vs Polars (Synthetic) & Kết luận trung thực</h2>
    <p class="muted">Cấu hình máy: {html.escape(str(e06_machine))}</p>
    {_render_table(bench_cols, bench_rows)}
    <pre>{html.escape((e06_sum or {}).get('honest_conclusion', 'Chạy e06_benchmark.py để sinh nhận xét.'))}</pre>
  </div>
</div>

<script>
  new Chart(document.getElementById('chartE03'), {{
    type: 'bar',
    data: {{
      labels: {e03_chart_labels},
      datasets: [{{ label: 'Negative Rate (%)', data: {e03_chart_neg}, backgroundColor: '#f87171' }}]
    }},
    options: {{ responsive: true, scales: {{ y: {{ beginAtZero: true, max: 100 }} }} }}
  }});
  new Chart(document.getElementById('chartE06'), {{
    type: 'bar',
    data: {{
      labels: {e06_labels},
      datasets: [
        {{ label: 'Polars (s)', data: {e06_polars}, backgroundColor: '#38bdf8' }},
        {{ label: 'PySpark Compute (s)', data: {e06_spark}, backgroundColor: '#fb923c' }}
      ]
    }},
    options: {{ responsive: true, scales: {{ y: {{ beginAtZero: true }} }} }}
  }});
</script>
</body>
</html>
"""
    out_html.parent.mkdir(parents=True, exist_ok=True)
    out_html.write_text(html_doc, encoding="utf-8")
    print(f"[OK] Đã xuất dashboard trực quan 6 job tại: {out_html.resolve()}")
    return out_html


if __name__ == "__main__":
    generate_pipeline_dashboard()