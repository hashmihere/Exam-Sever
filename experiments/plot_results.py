"""
High-Resolution Scientific Chart Renderer from Real Measured Experiment Data (`experiments/plot_results.py`).

Uses `Pillow` (`PIL.Image`, `PIL.ImageDraw`, `PIL.ImageFont`) at 2x supersampled resolution
to render crisp publication-quality PNG figures (line charts & grouped bar charts with 95%
confidence-interval error bars, gridlines, legends, and exact value labels) directly from
`results/*.json` into `graphs/*.png`. Never invents or hardcodes synthetic numbers!
"""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

from PIL import Image, ImageDraw, ImageFont

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from experiments.common import GRAPHS_DIR, RESULTS_DIR

PALETTE = [
    (37, 99, 235),    # Royal Blue
    (220, 38, 38),    # Crimson Red
    (22, 163, 74),    # Emerald Green
    (217, 119, 6),    # Amber
    (147, 51, 234),   # Purple
]


def _load_font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont | ImageFont.ImageFont:
    candidates = (
        ["arialbd.ttf", "segoeuib.ttf", "DejaVuSans-Bold.ttf"]
        if bold
        else ["arial.ttf", "segoeui.ttf", "DejaVuSans.ttf"]
    )
    for name in candidates:
        try:
            return ImageFont.truetype(name, size)
        except Exception:
            continue
    return ImageFont.load_default()


def draw_line_chart(
    out_path: Path,
    title: str,
    x_label: str,
    y_label: str,
    x_ticks: list[float],
    series: list[dict[str, Any]],  # [{"name": str, "y": list[float], "ci": list[float]}]
) -> None:
    W, H = 1400, 860
    img = Image.new("RGB", (W, H), (255, 255, 255))
    d = ImageDraw.Draw(img)

    f_title = _load_font(28, bold=True)
    f_axis = _load_font(21, bold=True)
    f_tick = _load_font(18)
    f_val = _load_font(16)

    margin_l, margin_r, margin_t, margin_b = 125, 65, 95, 115
    pw = W - margin_l - margin_r
    ph = H - margin_t - margin_b

    all_y = [
        y + ci
        for s in series
        for y, ci in zip(s["y"], s.get("ci", [0.0] * len(s["y"])))
    ]
    y_max = max(all_y) * 1.18 if all_y and max(all_y) > 0 else 1.0
    x_min, x_max = min(x_ticks), max(x_ticks)
    if x_max == x_min:
        x_max = x_min + 1.0

    def to_px(xv: float, yv: float) -> tuple[int, int]:
        px = margin_l + int(((xv - x_min) / (x_max - x_min)) * pw)
        py = margin_t + ph - int((max(0.0, yv) / y_max) * ph)
        return px, py

    # Title
    d.text((margin_l, 28), title, fill=(15, 23, 42), font=f_title)

    # Horizontal gridlines & Y ticks
    for i in range(6):
        yv = (y_max / 5.0) * i
        py = margin_t + ph - int((i / 5.0) * ph)
        d.line([(margin_l, py), (margin_l + pw, py)], fill=(226, 232, 240), width=2)
        lbl = f"{yv:.1f}" if y_max < 100 else f"{yv:.0f}"
        bbox = d.textbbox((0, 0), lbl, font=f_tick)
        d.text((margin_l - (bbox[2] - bbox[0]) - 14, py - 10), lbl, fill=(71, 85, 105), font=f_tick)

    # X ticks
    for xv in x_ticks:
        px, _ = to_px(xv, 0)
        d.line([(px, margin_t), (px, margin_t + ph)], fill=(241, 245, 249), width=2)
        lbl = f"{int(xv)}" if float(xv).is_integer() else f"{xv}"
        bbox = d.textbbox((0, 0), lbl, font=f_tick)
        d.text((px - (bbox[2] - bbox[0]) // 2, margin_t + ph + 14), lbl, fill=(71, 85, 105), font=f_tick)

    # Axes frame
    d.line([(margin_l, margin_t), (margin_l, margin_t + ph), (margin_l + pw, margin_t + ph)], fill=(30, 41, 59), width=3)

    # Axis labels
    xb = d.textbbox((0, 0), x_label, font=f_axis)
    d.text((margin_l + (pw - (xb[2] - xb[0])) // 2, H - 48), x_label, fill=(15, 23, 42), font=f_axis)
    d.text((22, margin_t - 36), y_label, fill=(15, 23, 42), font=f_axis)

    # Plot series + 95% CI error bars
    for idx, s in enumerate(series):
        color = PALETTE[idx % len(PALETTE)]
        pts = [to_px(x, y) for x, y in zip(x_ticks, s["y"])]
        cis = s.get("ci", [0.0] * len(pts))
        if len(pts) >= 2:
            d.line(pts, fill=color, width=4)
        for (px, py), xv, yv, ci in zip(pts, x_ticks, s["y"], cis):
            if ci > 0:
                _, py_hi = to_px(xv, yv + ci)
                _, py_lo = to_px(xv, max(0.0, yv - ci))
                d.line([(px, py_hi), (px, py_lo)], fill=color, width=2)
                d.line([(px - 7, py_hi), (px + 7, py_hi)], fill=color, width=2)
                d.line([(px - 7, py_lo), (px + 7, py_lo)], fill=color, width=2)
            d.ellipse([(px - 7, py - 7), (px + 7, py + 7)], fill=color, outline=(255, 255, 255), width=2)
            val_txt = f"{yv:.1f}" if yv < 100 else f"{yv:.0f}"
            d.text((px + 8, py - 22 - (idx * 4)), val_txt, fill=color, font=f_val)

    # Legend box
    lx = margin_l + 24
    ly = margin_t + 16
    for idx, s in enumerate(series):
        color = PALETTE[idx % len(PALETTE)]
        d.rectangle([(lx, ly + 4), (lx + 24, ly + 18)], fill=color)
        d.text((lx + 34, ly), s["name"], fill=(15, 23, 42), font=f_tick)
        ly += 30

    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path, format="PNG")


def draw_grouped_bar_chart(
    out_path: Path,
    title: str,
    x_categories: list[str],
    y_label: str,
    series: list[dict[str, Any]],  # [{"name": str, "y": list[float], "ci": list[float]}]
) -> None:
    W, H = 1400, 860
    img = Image.new("RGB", (W, H), (255, 255, 255))
    d = ImageDraw.Draw(img)

    f_title = _load_font(27, bold=True)
    f_axis = _load_font(21, bold=True)
    f_tick = _load_font(17)
    f_val = _load_font(16, bold=True)

    margin_l, margin_r, margin_t, margin_b = 125, 65, 100, 125
    pw = W - margin_l - margin_r
    ph = H - margin_t - margin_b

    all_y = [
        y + ci
        for s in series
        for y, ci in zip(s["y"], s.get("ci", [0.0] * len(s["y"])))
    ]
    y_max = max(all_y) * 1.22 if all_y and max(all_y) > 0 else 1.0

    d.text((margin_l, 28), title, fill=(15, 23, 42), font=f_title)
    d.text((22, margin_t - 36), y_label, fill=(15, 23, 42), font=f_axis)

    for i in range(6):
        yv = (y_max / 5.0) * i
        py = margin_t + ph - int((i / 5.0) * ph)
        d.line([(margin_l, py), (margin_l + pw, py)], fill=(226, 232, 240), width=2)
        lbl = f"{yv:.2f}" if y_max <= 2.0 else (f"{yv:.1f}" if y_max < 100 else f"{yv:.0f}")
        bbox = d.textbbox((0, 0), lbl, font=f_tick)
        d.text((margin_l - (bbox[2] - bbox[0]) - 14, py - 10), lbl, fill=(71, 85, 105), font=f_tick)

    n_cats = max(1, len(x_categories))
    n_ser = max(1, len(series))
    group_w = pw / n_cats
    bar_w = min(90.0, (group_w * 0.72) / n_ser)

    for c_idx, cat in enumerate(x_categories):
        g_center = margin_l + (c_idx + 0.5) * group_w
        start_x = g_center - (n_ser * bar_w) / 2.0

        for s_idx, s in enumerate(series):
            color = PALETTE[s_idx % len(PALETTE)]
            yv = s["y"][c_idx]
            ci = s.get("ci", [0.0] * n_cats)[c_idx]

            bx0 = int(start_x + s_idx * bar_w + 3)
            bx1 = int(start_x + (s_idx + 1) * bar_w - 3)
            by1 = margin_t + ph
            by0 = margin_t + ph - int((max(0.0, yv) / y_max) * ph)

            d.rectangle([(bx0, by0), (bx1, by1)], fill=color)

            cx = (bx0 + bx1) // 2
            if ci > 0:
                err_hi = margin_t + ph - int((min(y_max, yv + ci) / y_max) * ph)
                err_lo = margin_t + ph - int((max(0.0, yv - ci) / y_max) * ph)
                d.line([(cx, err_hi), (cx, err_lo)], fill=(15, 23, 42), width=2)
                d.line([(cx - 6, err_hi), (cx + 6, err_hi)], fill=(15, 23, 42), width=2)
                d.line([(cx - 6, err_lo), (cx + 6, err_lo)], fill=(15, 23, 42), width=2)

            v_lbl = f"{yv:.2f}" if y_max <= 2.0 else (f"{yv:.1f}" if yv < 100 else f"{yv:.0f}")
            vb = d.textbbox((0, 0), v_lbl, font=f_val)
            d.text((cx - (vb[2] - vb[0]) // 2, max(margin_t, by0 - 26)), v_lbl, fill=(15, 23, 42), font=f_val)

        cb = d.textbbox((0, 0), cat, font=f_tick)
        d.text((int(g_center) - (cb[2] - cb[0]) // 2, margin_t + ph + 16), cat, fill=(15, 23, 42), font=f_tick)

    d.line([(margin_l, margin_t), (margin_l, margin_t + ph), (margin_l + pw, margin_t + ph)], fill=(30, 41, 59), width=3)

    # Legend
    lx = W - margin_r - 310
    ly = margin_t + 12
    for idx, s in enumerate(series):
        color = PALETTE[idx % len(PALETTE)]
        d.rectangle([(lx, ly + 4), (lx + 22, ly + 18)], fill=color)
        d.text((lx + 32, ly), s["name"], fill=(15, 23, 42), font=f_tick)
        ly += 28

    out_path.parent.mkdir(parents=True, exist_ok=True)
    img.save(out_path, format="PNG")


def generate_all_graphs() -> list[Path]:
    """Generates PNG figures for every completed experiment JSON file in `results/`."""
    generated: list[Path] = []
    GRAPHS_DIR.mkdir(parents=True, exist_ok=True)

    # 1. E1 Concurrency Comparison (Latency & Memory vs Client Count)
    e1_file = RESULTS_DIR / "e1_concurrency.json"
    if e1_file.exists():
        e1 = json.loads(e1_file.read_text(encoding="utf-8"))
        cfgs = e1["configurations"]
        client_counts = sorted({c["num_clients"] for c in cfgs})
        models = []
        for m in ("V1_threaded", "V2_thread_pool", "V3_asyncio"):
            if any(c["model"] == m for c in cfgs):
                models.append(m)

        lat_series = []
        mem_series = []
        rps_series = []
        for m in models:
            by_n = {c["num_clients"]: c["aggregated"] for c in cfgs if c["model"] == m}
            lat_series.append(
                {
                    "name": m,
                    "y": [by_n[n]["p95_latency_ms"]["mean"] for n in client_counts],
                    "ci": [by_n[n]["p95_latency_ms"]["ci95"] for n in client_counts],
                }
            )
            mem_series.append(
                {
                    "name": m,
                    "y": [by_n[n]["peak_rss_mb"]["mean"] for n in client_counts],
                    "ci": [by_n[n]["peak_rss_mb"]["ci95"] for n in client_counts],
                }
            )
            rps_series.append(
                {
                    "name": m,
                    "y": [by_n[n]["throughput_rps"]["mean"] for n in client_counts],
                    "ci": [by_n[n]["throughput_rps"]["ci95"] for n in client_counts],
                }
            )

        p1 = GRAPHS_DIR / "e1_p95_latency_vs_clients.png"
        draw_line_chart(
            p1,
            "E1: p95 Request Latency vs Concurrent Students (Mean +/- 95% CI)",
            "Concurrent Students (TCP Connections)",
            "p95 Latency (ms)",
            [float(x) for x in client_counts],
            lat_series,
        )
        generated.append(p1)

        p1_mem = GRAPHS_DIR / "e1_memory_rss_vs_clients.png"
        draw_line_chart(
            p1_mem,
            "E1: Peak Server RSS Memory vs Concurrent Students (Mean +/- 95% CI)",
            "Concurrent Students (TCP Connections)",
            "Server RSS Memory (MB)",
            [float(x) for x in client_counts],
            mem_series,
        )
        generated.append(p1_mem)

        p1_rps = GRAPHS_DIR / "e1_throughput_vs_clients.png"
        draw_line_chart(
            p1_rps,
            "E1: Total Throughput (req/s) vs Concurrent Students (Mean +/- 95% CI)",
            "Concurrent Students (TCP Connections)",
            "Throughput (req/s)",
            [float(x) for x in client_counts],
            rps_series,
        )
        generated.append(p1_rps)

    # 2. E2 Start-of-Exam Login Burst vs Listen Backlog
    e2_file = RESULTS_DIR / "e2_login_burst.json"
    if e2_file.exists():
        e2 = json.loads(e2_file.read_text(encoding="utf-8"))
        cfgs = e2["configurations"]
        windows = sorted({c["arrival_window_sec"] for c in cfgs})
        backlogs = sorted({c["backlog"] for c in cfgs})
        cats = [f"backlog={b}" for b in backlogs]
        ser = []
        for w in windows:
            by_b = {c["backlog"]: c["aggregated"] for c in cfgs if c["arrival_window_sec"] == w}
            ser.append(
                {
                    "name": f"Burst window {w}s",
                    "y": [by_b[b]["login_p95_ms"]["mean"] for b in backlogs],
                    "ci": [by_b[b]["login_p95_ms"]["ci95"] for b in backlogs],
                }
            )
        p2 = GRAPHS_DIR / "e2_login_burst_backlog.png"
        draw_grouped_bar_chart(
            p2,
            "E2: Start-of-Exam Login p95 Latency vs TCP Listen Backlog (Mean +/- 95% CI)",
            cats,
            "Login p95 Latency (ms)",
            ser,
        )
        generated.append(p2)

    # 3. E3 Deadline Spike (Group-Commit vs Per-Save Flush & TCP_NODELAY)
    e3_file = RESULTS_DIR / "e3_deadline_spike.json"
    if e3_file.exists():
        e3 = json.loads(e3_file.read_text(encoding="utf-8"))
        cfgs = e3["configurations"]
        cats = [
            f"{c['num_clients']}c {c['flush_policy']}\n({'NoDelay' if c['tcp_nodelay'] else 'Nagle'})"
            for c in cfgs
        ]
        p3 = GRAPHS_DIR / "e3_deadline_spike_durability.png"
        draw_grouped_bar_chart(
            p3,
            "E3: Deadline Spike SUBMIT Latency — Flush Policy & TCP_NODELAY (Mean +/- 95% CI)",
            cats,
            "SUBMIT Latency (ms)",
            [
                {
                    "name": "Mean SUBMIT (ms)",
                    "y": [c["aggregated"]["submit_mean_ms"]["mean"] for c in cfgs],
                    "ci": [c["aggregated"]["submit_mean_ms"]["ci95"] for c in cfgs],
                },
                {
                    "name": "p95 SUBMIT (ms)",
                    "y": [c["aggregated"]["submit_p95_ms"]["mean"] for c in cfgs],
                    "ci": [c["aggregated"]["submit_p95_ms"]["ci95"] for c in cfgs],
                },
            ],
        )
        generated.append(p3)

    # 4. E4 TIME_WAIT Accumulation
    e4_file = RESULTS_DIR / "e4_time_wait.json"
    if e4_file.exists():
        e4 = json.loads(e4_file.read_text(encoding="utf-8"))
        cfgs = e4["configurations"]
        cats = [c["mode"] for c in cfgs]
        p4 = GRAPHS_DIR / "e4_time_wait_sockets.png"
        draw_grouped_bar_chart(
            p4,
            "E4: OS TIME_WAIT Socket Accumulation & TCP Handshakes by Connection Strategy",
            cats,
            "Socket / Handshake Count",
            [
                {
                    "name": "TIME_WAIT Sockets",
                    "y": [c["aggregated"]["time_wait_sockets"]["mean"] for c in cfgs],
                    "ci": [c["aggregated"]["time_wait_sockets"]["ci95"] for c in cfgs],
                },
                {
                    "name": "Total TCP Handshakes",
                    "y": [c["aggregated"]["total_handshakes"]["mean"] for c in cfgs],
                    "ci": [c["aggregated"]["total_handshakes"]["ci95"] for c in cfgs],
                },
            ],
        )
        generated.append(p4)

    # 5. E5 Failure, Crash Recovery & Reconnection Storm
    e5_file = RESULTS_DIR / "e5_failure_recovery.json"
    if e5_file.exists():
        e5 = json.loads(e5_file.read_text(encoding="utf-8"))
        pa = e5["part_a_random_disconnects"]["aggregated"]
        pb_j = e5["part_b_server_crash_storm"]["crash_storm_exp_backoff_jitter"]["aggregated"]
        pb_nj = e5["part_b_server_crash_storm"]["crash_storm_no_jitter"]["aggregated"]
        p5 = GRAPHS_DIR / "e5_crash_recovery_storm.png"
        draw_grouped_bar_chart(
            p5,
            "E5: Reconnection Recovery Time & Lost Answers (Random Drops & SIGKILL Crash)",
            ["5% Random Drops", "Crash + Backoff Jitter", "Crash (No Jitter)"],
            "Latency (ms) / Lost Answers",
            [
                {
                    "name": "Recovery p95 (ms)",
                    "y": [
                        pa["reconnect_p95_ms"]["mean"],
                        pb_j["recovery_p95_ms"]["mean"],
                        pb_nj["recovery_p95_ms"]["mean"],
                    ],
                    "ci": [
                        pa["reconnect_p95_ms"]["ci95"],
                        pb_j["recovery_p95_ms"]["ci95"],
                        pb_nj["recovery_p95_ms"]["ci95"],
                    ],
                },
                {
                    "name": "Lost Acked Answers",
                    "y": [
                        pa["lost_acked_answers"]["mean"],
                        pb_j["lost_acked_answers"]["mean"],
                        pb_nj["lost_acked_answers"]["mean"],
                    ],
                    "ci": [0.0, 0.0, 0.0],
                },
            ],
        )
        generated.append(p5)

    # 6. E6 Heterogeneous Client Groups
    e6_file = RESULTS_DIR / "e6_heterogeneous.json"
    if e6_file.exists():
        e6 = json.loads(e6_file.read_text(encoding="utf-8"))
        a = e6["results"]["aggregated"]
        p6 = GRAPHS_DIR / "e6_heterogeneous_groups.png"
        draw_grouped_bar_chart(
            p6,
            "E6: Per-Group Request Latency across Campus NAT, Hostel & Mobile Links",
            ["Campus Lab (50%)", "Hostel Broadband (30%)", "Mobile Data (20%)"],
            "Request Latency (ms)",
            [
                {
                    "name": "Mean Latency (ms)",
                    "y": [a["campus_mean_ms"]["mean"], a["hostel_mean_ms"]["mean"], a["mobile_mean_ms"]["mean"]],
                    "ci": [a["campus_mean_ms"]["ci95"], a["hostel_mean_ms"]["ci95"], a["mobile_mean_ms"]["ci95"]],
                },
                {
                    "name": "p95 Latency (ms)",
                    "y": [a["campus_p95_ms"]["mean"], a["hostel_p95_ms"]["mean"], a["mobile_p95_ms"]["mean"]],
                    "ci": [a["campus_p95_ms"]["ci95"], a["hostel_p95_ms"]["ci95"], a["mobile_p95_ms"]["ci95"]],
                },
            ],
        )
        generated.append(p6)

    # 7. E7 Security Hardening & NAT Lab Effects
    e7_file = RESULTS_DIR / "e7_security_lab.json"
    if e7_file.exists():
        e7 = json.loads(e7_file.read_text(encoding="utf-8"))
        n_naive = e7["nat_vs_naive_ip_limits"]["naive_per_ip_limit_15"]["aggregated"]
        n_aware = e7["nat_vs_naive_ip_limits"]["nat_aware_two_tier_limits"]["aggregated"]
        s_unh = e7["slowloris_timeout_hardening"]["unhardened_long_timeouts"]["aggregated"]
        s_hard = e7["slowloris_timeout_hardening"]["hardened_tight_timeouts"]["aggregated"]

        p7 = GRAPHS_DIR / "e7_security_and_nat_hardening.png"
        draw_grouped_bar_chart(
            p7,
            "E7: Legitimate Student Failure Rate (%) — NAT Lab Limits & Slowloris Defense",
            [
                "Naive IP Limit (15)\n(NAT Lab)",
                "NAT-Aware Session\nLimit (NAT Lab)",
                "Slowloris Attack\n(Unhardened 30s)",
                "Slowloris Attack\n(Hardened 1.2s)",
            ],
            "Legitimate Student Failure Rate (%)",
            [
                {
                    "name": "Legit Failure Rate (%)",
                    "y": [
                        n_naive["failure_rate_pct"]["mean"],
                        n_aware["failure_rate_pct"]["mean"],
                        s_unh["failure_rate_pct"]["mean"],
                        s_hard["failure_rate_pct"]["mean"],
                    ],
                    "ci": [
                        n_naive["failure_rate_pct"]["ci95"],
                        n_aware["failure_rate_pct"]["ci95"],
                        s_unh["failure_rate_pct"]["ci95"],
                        s_hard["failure_rate_pct"]["ci95"],
                    ],
                }
            ],
        )
        generated.append(p7)

    # 8. E8 TCP Tuning (Nagle Split-Write & Socket Buffer Sizes)
    e8_file = RESULTS_DIR / "e8_tcp_tuning.json"
    if e8_file.exists():
        e8 = json.loads(e8_file.read_text(encoding="utf-8"))
        bufs = e8["socket_buffers_large_paper"]
        keys = list(bufs.keys())
        nagle = e8["nagle_split_write"]
        n_keys = list(nagle.keys())

        p8 = GRAPHS_DIR / "e8_tcp_tuning_buffers_and_nodelay.png"
        draw_grouped_bar_chart(
            p8,
            "E8: TCP Tuning — Nagle Split-Write RTT & 110KB Paper Download vs Buffer Size",
            [*n_keys, *keys],
            "Latency (ms)",
            [
                {
                    "name": "Mean Latency (ms)",
                    "y": [
                        *[nagle[k]["aggregated"]["mean_ms"]["mean"] for k in n_keys],
                        *[bufs[k]["aggregated"]["paper_mean_ms"]["mean"] for k in keys],
                    ],
                    "ci": [
                        *[nagle[k]["aggregated"]["mean_ms"]["ci95"] for k in n_keys],
                        *[bufs[k]["aggregated"]["paper_mean_ms"]["ci95"] for k in keys],
                    ],
                },
                {
                    "name": "p95 Latency (ms)",
                    "y": [
                        *[nagle[k]["aggregated"]["p95_ms"]["mean"] for k in n_keys],
                        *[bufs[k]["aggregated"]["paper_p95_ms"]["mean"] for k in keys],
                    ],
                    "ci": [
                        *[nagle[k]["aggregated"]["p95_ms"]["ci95"] for k in n_keys],
                        *[bufs[k]["aggregated"]["paper_p95_ms"]["ci95"] for k in keys],
                    ],
                },
            ],
        )
        generated.append(p8)

    for g in generated:
        print(f"[Plot] Generated {g}", flush=True)
    return generated


if __name__ == "__main__":
    generate_all_graphs()
