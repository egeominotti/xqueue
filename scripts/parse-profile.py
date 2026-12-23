#!/usr/bin/env python3
"""
Parse per-workload profiling artifacts (workload.json, perf-stat.csv, perf-report.txt,
alloc.json) into a concise, actionable Markdown report attributing CPU cycles, lock
contention, syscalls, and heap allocations to exact subsystems without touching
business logic.
"""

from __future__ import annotations

import json
import os
import re
import sys
from pathlib import Path

CATEGORIES: list[tuple[str, list[str]]] = [
    ("SSE / Events Broadcast", ["sse_events", "SseHub", "compact_sse_event_payload", "EventsManager", "emit_rich_event", "emit_event", "JobEvent", "broadcast::"]),
    ("Lock / Contention", ["parking_lot", "raw_rwlock", "raw_mutex", "futex", "pthread_mutex", "spin_lock", "osq_lock", "rwsem", "__pv_queued_spin"]),
    ("Codec / MsgPack", ["rmpv", "rmp::", "decode_wire_value", "scan_msgpack", "extract_fast_push", "encode_frame", "encode_js_safe", "parse_job_input", "json_to_rmpv", "utf8", "simdutf"]),
    ("HTTP / JSON", ["serde_json", "axum", "hyper", "h2::", "tower", "http::"]),
    ("io_uring / Kernel IO", ["io_uring", "tcp_", "sock_", "__sys_", "syscall", "entry_SYSCALL", "copy_user", "copyout", "copyin", "ep_poll", "vfs_", "sk_stream", "inet_", "ip_", "loopback", "netif_"]),
    ("Allocator (mimalloc)", ["mi_", "_mi_", "mimalloc", "CountingMiMalloc", "malloc", "free", "realloc", "alloc::raw_vec", "__rust_alloc"]),
    ("Tokio / Async", ["tokio::", "mio::", "futures_util", "core::task"]),
    ("SQLite / Storage", ["sqlite3", "rusqlite", "write_buffer", "SqliteStore", "fdatasync", "fsync", "ext4", "zfs"]),
    ("Engine / Slab / Heap", ["xqueue_engine", "xqueue_core", "xqueue_server::tcp", "xqueue_server::tcp_dispatch", "hashbrown", "ahash", "dashmap", "uuid"]),
]


def readable_rust_sym(sym: str) -> str:
    # Compact Rust v0 mangled symbols into readable path tokens when perf lacks v0 demangler
    if sym.startswith("_R"):
        parts = re.findall(r"(?<![A-Za-z0-9_])(\d+)([A-Za-z_][A-Za-z0-9_]*)", sym)
        tokens: list[str] = []
        for num_s, ident in parts:
            n = int(num_s)
            if 2 <= n <= len(ident):
                tokens.append(ident[:n])
        if tokens:
            return "::".join(tokens[-6:])
    return sym


def classify_symbol(dso: str, sym: str) -> str:
    low = f"{dso} {sym}".lower()
    if "[kernel" in dso.lower() or "vmlinux" in dso.lower():
        if any(k in low for k in ("futex", "spin_lock", "osq_lock", "rwsem", "pv_queued_spin")):
            return "Lock / Contention"
        if any(k in low for k in ("ext4", "zfs", "vfs_fsync", "fdatasync", "blk_")):
            return "SQLite / Storage"
        return "io_uring / Kernel IO"
    for cat, needles in CATEGORIES:
        for n in needles:
            if n.lower() in low:
                return cat
    return "Other"


def parse_perf_report(path: Path) -> tuple[dict[str, float], list[tuple[float, str, str]]]:
    buckets: dict[str, float] = {}
    agg_syms: dict[tuple[str, str], float] = {}
    if not path.exists():
        return buckets, []
    # Matches: "  7.04%  tokio-rt-worker  xqueue  [.] _R..."
    line_re = re.compile(r"^\s*(\d+\.\d+)%\s+(\S+)\s+(\S+)\s+\[.\]\s+(.+?)\s*$")
    for raw in path.read_text(errors="replace").splitlines():
        m = line_re.match(raw)
        if not m:
            continue
        pct = float(m.group(1))
        dso = m.group(3)
        sym = readable_rust_sym(m.group(4))
        cat = classify_symbol(dso, sym)
        buckets[cat] = buckets.get(cat, 0.0) + pct
        key = (dso, sym)
        agg_syms[key] = agg_syms.get(key, 0.0) + pct
    top = sorted(((pct, dso, sym) for (dso, sym), pct in agg_syms.items()), key=lambda x: -x[0])[:15]
    return buckets, top


def parse_perf_stat(path: Path) -> dict[str, float]:
    out: dict[str, float] = {}
    if not path.exists():
        return out
    for line in path.read_text(errors="replace").splitlines():
        parts = line.split(",")
        if len(parts) < 3:
            continue
        val_s, _, event = parts[0].strip(), parts[1].strip(), parts[2].strip()
        try:
            out[event] = float(val_s)
        except ValueError:
            continue
    return out


def fmt_int(n: float | int) -> str:
    return f"{int(round(n)):,}"


def main() -> None:
    if len(sys.argv) < 3:
        print("Usage: parse-profile.py <raw-dir> <out-md>", file=sys.stderr)
        sys.exit(2)
    raw_dir = Path(sys.argv[1])
    out_md = Path(sys.argv[2])

    workloads = sorted(p for p in raw_dir.iterdir() if p.is_dir())
    lines: list[str] = [
        "# xqueue Profiling Report",
        "",
        "Zero-business-logic profiling across isolated workloads (`perf stat` + `perf record -F 999 -g` + `prof-alloc`).",
        "",
        "## Overview",
        "",
        "| Workload | Ops/s | p50 (ms) | p99 (ms) | RSS (MiB) | Allocs/op | Bytes/op | IPC | Cache Miss % | CtxSw / kops |",
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]

    details: list[str] = []
    ranked_targets: dict[str, list[tuple[str, float]]] = {}

    for wdir in workloads:
        wfile = wdir / "workload.json"
        if not wfile.exists():
            continue
        w = json.loads(wfile.read_text())
        ops = max(int(w.get("ops", 1)), 1)
        alloc = json.loads((wdir / "alloc.json").read_text()) if (wdir / "alloc.json").exists() else {}
        stat = parse_perf_stat(wdir / "perf-stat.csv")
        buckets, top = parse_perf_report(wdir / "perf-report.txt")

        allocs_per_op = alloc.get("allocs", 0) / ops if alloc else 0.0
        bytes_per_op = alloc.get("allocBytes", 0) / ops if alloc else 0.0
        cycles = stat.get("cycles", 0.0)
        insns = stat.get("instructions", 0.0)
        ipc = f"{insns / cycles:.2f}" if cycles > 0 and insns > 0 else "n/a"
        cref = stat.get("cache-references", 0.0)
        cmiss = stat.get("cache-misses", 0.0)
        cmiss_pct = f"{(cmiss / cref) * 100:.1f}%" if cref > 0 else "n/a"
        ctx = stat.get("context-switches", 0.0)
        ctx_kops = f"{(ctx / ops) * 1000:.1f}" if ctx > 0 else "n/a"

        lines.append(
            f"| `{w['workload']}` | {fmt_int(w['opsPerSec'])} | {w['p50Ms']} | {w['p99Ms']} | "
            f"{w['rssMb']} | {allocs_per_op:.1f} | {fmt_int(bytes_per_op)} | {ipc} | {cmiss_pct} | {ctx_kops} |"
        )

        for cat, pct in buckets.items():
            ranked_targets.setdefault(cat, []).append((w["workload"], pct))

        details.append(f"\n### `{w['workload']}` ({fmt_int(w['opsPerSec'])} ops/s, {allocs_per_op:.1f} allocs/op, {fmt_int(bytes_per_op)} B/op)\n")
        if buckets:
            details.append("**Subsystem CPU breakdown (self %):**\n")
            for cat, pct in sorted(buckets.items(), key=lambda kv: -kv[1]):
                details.append(f"- **{cat}**: {pct:.1f}%")
            details.append("")
        if top:
            details.append("**Top self-CPU symbols:**\n")
            details.append("| Self % | DSO | Symbol |")
            details.append("| ---: | :--- | :--- |")
            for pct, dso, sym in top:
                short_sym = sym if len(sym) <= 95 else sym[:92] + "..."
                details.append(f"| {pct:.2f}% | `{dso}` | `{short_sym}` |")

    lines.append("")
    lines.append("## Highest-Leverage Optimization Targets (By Measured CPU Share)")
    lines.append("")
    for cat, items in sorted(
        ranked_targets.items(),
        key=lambda kv: -max(p for _, p in kv[1]),
    ):
        top_w = ", ".join(f"`{wn}` {p:.1f}%" for wn, p in sorted(items, key=lambda x: -x[1])[:3])
        lines.append(f"- **{cat}**: {top_w}")

    lines.extend(details)
    out_md.write_text("\n".join(lines) + "\n")
    print(f"Wrote profiling report to {out_md}")


if __name__ == "__main__":
    main()
