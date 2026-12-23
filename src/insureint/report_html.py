"""One self-contained HTML report (inline SVG, no JavaScript, no external requests): KPIs, data-quality scorecard, reconciliation
tie-outs, financial charts. Built from the warehouse tables, so it shows exactly what a BI tool pointed at the database would."""

from __future__ import annotations

import html
import json

import pandas as pd

from insureint.quality import rules as Q

CSS = """
:root{--bg:#f6f7f9;--card:#fff;--ink:#14181f;--mute:#5b6573;--line:#dfe3e9;--blue:#2459c9;--red:#c43d2e;--amber:#b7791f;--green:#1f8a4c;--grey:#8a93a1}
@media (prefers-color-scheme:dark){:root{--bg:#0f1318;--card:#171c23;--ink:#e8ebf0;--mute:#9aa4b2;--line:#2a313b;--blue:#6e9bff;--red:#ff7b6b;--amber:#e0b050;--green:#4cc27f;--grey:#6b7685}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--ink);font:14px/1.45 system-ui,sans-serif}main{max-width:1100px;margin:0 auto;padding:20px 16px 40px}
h1{font-size:20px;margin:0 0 2px}h2{font-size:13px;margin:0 0 8px;color:var(--mute);font-weight:600;text-transform:uppercase;letter-spacing:.04em}.sub{color:var(--mute);margin-bottom:16px}
.grid{display:grid;gap:12px}.kpis{grid-template-columns:repeat(auto-fit,minmax(150px,1fr))}.two{grid-template-columns:repeat(auto-fit,minmax(320px,1fr));margin-top:12px}
.card{background:var(--card);border:1px solid var(--line);border-radius:8px;padding:12px 14px;overflow-x:auto}.kpi b{display:block;font-size:22px}.kpi span{color:var(--mute);font-size:12px}
table{width:100%;border-collapse:collapse;font-size:13px}th,td{text-align:left;padding:4px 6px;border-bottom:1px solid var(--line)}th{color:var(--mute);font-weight:600}td.n{text-align:right;font-variant-numeric:tabular-nums}
.t-PASS{color:var(--green);font-weight:700}.t-WARN{color:var(--amber);font-weight:700}.t-FAIL,.t-ERROR{color:var(--red);font-weight:700}svg{width:100%;height:auto;display:block}svg text{fill:var(--mute);font-size:10px}.note{color:var(--mute);font-size:12px;margin-top:14px}
"""


def _bars(labels, series: dict[str, list[float]], colors: list[str], w=520, fmt="{:,.0f}") -> str:
    if not labels:
        return '<svg viewBox="0 0 420 40"><text x="10" y="24">no data</text></svg>'
    top = max([max(v) for v in series.values()] + [1e-9])
    n, k = len(labels), len(series)
    gw = (w - 40) / n
    bw = max(2, gw / (k + 1))
    out = [f'<svg viewBox="0 0 {w} 150" role="img">', f'<line x1="30" y1="120" x2="{w - 5}" y2="120" stroke="var(--line)"/>', f'<text x="0" y="12">{fmt.format(top)}</text>']
    for i, lab in enumerate(labels):
        for j, (_, vals) in enumerate(series.items()):
            h = vals[i] / top * 100
            out.append(f'<rect x="{30 + i * gw + j * bw:.1f}" y="{120 - h:.1f}" width="{bw:.1f}" height="{h:.1f}" fill="var(--{colors[j]})" rx="1"/>')
        if n <= 14 or i % max(1, n // 12) == 0:
            out.append(f'<text x="{30 + i * gw:.1f}" y="134" transform="rotate(35 {30 + i * gw:.1f} 134)">{html.escape(str(lab))}</text>')
    legend = " &middot; ".join(f'<span style="color:var(--{c})">&#9632;</span> {html.escape(k_)}' for k_, c in zip(series, colors, strict=False))
    return "".join(out) + "</svg>" + f'<div class="note">{legend}</div>'


def _line(vals: list[float], color="blue", w=420, h=100) -> str:
    if len(vals) < 2:
        return '<svg viewBox="0 0 420 40"><text x="10" y="24">needs two or more runs</text></svg>'
    lo, hi = min(vals), max(vals)
    span = max(hi - lo, 1e-9)
    pts = " ".join(f"{30 + i * (w - 40) / (len(vals) - 1):.1f},{h - 15 - (v - lo) / span * (h - 30):.1f}" for i, v in enumerate(vals))
    return (f'<svg viewBox="0 0 {w} {h}"><polyline fill="none" stroke="var(--{color})" stroke-width="2" points="{pts}"/><text x="0" y="12">{hi:.2f}</text>'
            f'<text x="0" y="{h - 16}">{lo:.2f}</text><text x="{w - 5}" y="{h - 2}" text-anchor="end">latest {vals[-1]:.2f}</text></svg>')


def _table(df: pd.DataFrame, num_cols=(), status_col: str | None = None, limit: int = 40) -> str:
    if df is None or df.empty:
        return "<p class='note'>none</p>"
    head = "".join(f"<th>{html.escape(str(c))}</th>" for c in df.columns)
    body = ""
    for r in df.head(limit).itertuples(index=False):
        cells = ""
        for c, v in zip(df.columns, r, strict=True):
            if c == status_col:
                cells += f"<td class='t-{v}'>{v}</td>"
            elif c in num_cols and isinstance(v, (int, float)) and not pd.isna(v):
                cells += f"<td class='n'>{v:,.2f}</td>" if isinstance(v, float) and not float(v).is_integer() else f"<td class='n'>{int(v):,}</td>"
            else:
                cells += f"<td>{html.escape('' if pd.isna(v) else str(v))}</td>"
        body += f"<tr>{cells}</tr>"
    return f"<table><tr>{head}</tr>{body}</table>"


def render(wh) -> str:
    runs = wh.read("pipeline_runs").sort_values("started_at")
    last = runs.iloc[-1] if len(runs) else None
    dq_all = wh.read("dq_results")
    dq = dq_all[dq_all["run_id"] == last["run_id"]] if last is not None and len(dq_all) else dq_all
    sc = Q.scorecard(dq) if len(dq) else pd.DataFrame()
    status = Q.overall_status(dq) if len(dq) else "n/a"
    mp = wh.read("rpt_monthly_premium").sort_values("month") if "rpt_monthly_premium" in wh.tables() else pd.DataFrame()
    lr = wh.read("rpt_loss_ratio_product") if "rpt_loss_ratio_product" in wh.tables() else pd.DataFrame()
    ag = wh.read("rpt_arrears_ageing") if "rpt_arrears_ageing" in wh.tables() else pd.DataFrame()
    rs = wh.read("recon_summary") if "recon_summary" in wh.tables() else pd.DataFrame()
    billed, coll = (float(mp["premium_billed"].sum()), float(mp["premium_collected"].sum())) if len(mp) else (0.0, 0.0)
    inc = float(lr["incurred"].sum()) if len(lr) else 0.0
    kp = [("Customers (current)", f"{int(wh.read('dim_customer', 'is_current = ' + ('1' if wh.engine.dialect.name == 'sqlite' else 'TRUE')).shape[0]):,}"),
          ("Policies", f"{wh.count('dim_policy'):,}"), ("Premium billed", f"R {billed:,.0f}"), ("Premium collected", f"R {coll:,.0f}"),
          ("Claims incurred", f"R {inc:,.0f}"), ("Loss ratio", f"{inc / billed:.1%}" if billed else "n/a"), ("DQ score", f"{sc.iloc[-1]['score']:.1f}" if len(sc) else "n/a")]
    kpis = "".join(f'<div class="card kpi"><b>{v}</b><span>{html.escape(k)}</span></div>' for k, v in kp)
    bad = dq[dq["status"].isin(["WARN", "FAIL", "ERROR"])].sort_values(["status", "pass_rate"])[["rule_id", "checked", "failed", "pass_rate", "status", "sample"]] if len(dq) else dq
    trend = Q.trend(dq_all) if len(dq_all) else pd.DataFrame()
    rec = ""
    if len(rs):
        pick = rs[rs["metric"].isin(["claims_system_paid_total", "ledger_total", "difference", "explained_by_exceptions", "unexplained", "expected_total",
                                     "received_total_known_policies", "arrears_total", "overpaid_total"])]
        rec = _table(pick.assign(value=[v for v in pick["value"]]))
    return f"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Insurance Data Platform - Report</title><style>{CSS}</style></head><body><main>
<h1>Insurance Data Integration Platform - report</h1>
<div class="sub">SYNTHETIC data &middot; last run {html.escape(str(last['run_id']) if last is not None else 'none')} ({html.escape(str(last['status']) if last is not None else '')}, as-of {html.escape(str(last['as_of']) if last is not None else '')}) &middot; data quality: <span class="t-{status if status != 'n/a' else 'WARN'}">{status}</span></div>
<div class="grid kpis">{kpis}</div>
<div class="grid two"><div class="card"><h2>Premium billed vs collected, by month (R)</h2>{_bars(list(mp['month']) if len(mp) else [], {'billed': list(mp['premium_billed']), 'collected': list(mp['premium_collected'])} if len(mp) else {}, ['grey', 'blue'])}</div>
<div class="card"><h2>Loss ratio by product (incurred / billed)</h2>{_bars(list(lr['product']) if len(lr) else [], {'loss ratio': [float(x) if x == x else 0 for x in lr['loss_ratio']]} if len(lr) else {}, ['red'], fmt='{:.2f}')}</div>
<div class="card"><h2>Unpaid installments by age (R)</h2>{_bars(list(ag['bucket']) if len(ag) else [], {'amount': list(ag['amount'])} if len(ag) else {}, ['amber'])}</div>
<div class="card"><h2>Data-quality score by run</h2>{_line([float(x) for x in trend['score']]) if len(trend) else _line([])}</div></div>
<div class="card" style="margin-top:12px"><h2>Data-quality scorecard (latest run)</h2>{_table(sc, num_cols=('score',))}</div>
<div class="card" style="margin-top:12px"><h2>Rules not passing (latest run)</h2>{_table(bad, num_cols=('pass_rate',), status_col='status')}</div>
<div class="card" style="margin-top:12px"><h2>Reconciliation tie-outs (R)</h2>{rec}</div>
<p class="note">Premium billed = installments due x monthly premium (a due-schedule proxy, not IFRS 17 earned premium). Loss ratio = incurred (paid + reserve) / billed, cumulative.
Rendered from the warehouse tables; with the injected problem rates of the simulated feeds several rules WARN/FAIL on purpose.</p>
</main></body></html>"""


__all__ = ["render", "json"]
