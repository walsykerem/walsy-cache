#!/usr/bin/env python3
"""Prints the English speed table, taking the median across bench/results/round-*."""
import glob
import json
import os
import statistics

ORDER = ["Python", "TypeScript", "Go", "Rust"]
FILES = {"python": "Python", "typescript": "TypeScript", "go": "Go", "rust": "Rust"}
HEADER = (
    "| Language | Client | Sequential ops/s | Mean ms | p50 ms | p99 ms | Concurrent ops/s |"
)
RULE = "| --- | --- | ---: | ---: | ---: | ---: | ---: |"
METRICS = {
    "native": ("seq_ops_per_s", "seq_mean_ms", "seq_p50_ms", "seq_p99_ms", "conc_ops_per_s"),
    "client": ("seq_ops_per_s", "seq_mean_ms", "seq_p50_ms", "seq_p99_ms", "conc_ops_per_s"),
    "client_batch": ("seq_ops_per_s", "seq_mean_ms", "seq_p50_ms", "seq_p99_ms", "conc_ops_per_s"),
}


def sources(file):
    rounds = sorted(glob.glob(f"bench/results/round-*/{file}.json"))
    if rounds:
        return rounds
    plain = f"bench/results/{file}.json"
    return [plain] if os.path.exists(plain) else []


def median_row(file, language):
    paths = sources(file)
    if not paths:
        return None
    runs = []
    for path in paths:
        with open(path, encoding="utf-8") as handle:
            runs.append(json.load(handle))
    row = {"language": language}
    for mode, keys in METRICS.items():
        if any(mode not in run for run in runs):
            row[mode] = dict.fromkeys(keys)
            continue
        row[mode] = {
            key: statistics.median(run[mode][key] for run in runs) for key in keys
        }
    checks = [run.get("checks") for run in runs]
    row["checks"] = (
        {
            "passed": min(check["passed"] for check in checks),
            "failed": max(check["failed"] for check in checks),
        }
        if all(checks)
        else {"passed": 0, "failed": 0}
    )
    return row


def metric(row, key):
    value = row.get(key)
    if value is None:
        return "-"
    return f"{value:.3f}" if "ms" in key else f"{value:.0f}"


def mode_line(language, label, row):
    cells = " | ".join(metric(row, key) for key in METRICS["native"])
    return f"| {language} | {label} | {cells} |"


def main():
    rows = {}
    for file, language in FILES.items():
        row = median_row(file, language)
        if row:
            rows[language] = row
    print(HEADER)
    print(RULE)
    for language in ORDER:
        row = rows.get(language)
        if not row:
            print(f"| {language} | - | - | - | - | - | - |")
            continue
        print(mode_line(language, "native HTTP", row["native"]))
        print(mode_line(language, "walsy client", row["client"]))
        print(mode_line(language, "walsy client + batch", row["client_batch"]))
    checks = [
        f"{language} {row['checks']['passed']}/{row['checks']['passed'] + row['checks']['failed']}"
        for language, row in rows.items()
    ]
    print("\nBatch mode sends 100 commands per request; its latency columns are per request.")
    if checks:
        print("Correctness checks passed: " + ", ".join(checks))


if __name__ == "__main__":
    main()
