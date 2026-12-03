#!/usr/bin/env python3
"""Prints the English speed table from the four client result files."""
import json
import os

ORDER = ["Python", "TypeScript", "Go", "Rust"]
FILES = {
    "python": "Python",
    "typescript": "TypeScript",
    "go": "Go",
    "rust": "Rust",
}


def load():
    rows = {}
    for file, language in FILES.items():
        path = f"bench/results/{file}.json"
        if os.path.exists(path):
            with open(path, encoding="utf-8") as handle:
                rows[language] = json.load(handle)
    return rows


def main():
    rows = load()
    header = "| Language | Sequential ops/s | Mean ms | p50 ms | p99 ms | Concurrent ops/s |"
    rule = "| --- | ---: | ---: | ---: | ---: | ---: |"
    print(header)
    print(rule)
    for language in ORDER:
        row = rows.get(language)
        if not row:
            print(f"| {language} | - | - | - | - | - |")
            continue
        print(
            f"| {language} | {row['seq_ops_per_s']:.0f} | {row['seq_mean_ms']:.3f} "
            f"| {row['seq_p50_ms']:.3f} | {row['seq_p99_ms']:.3f} "
            f"| {row['conc_ops_per_s']:.0f} |"
        )
    pipelined = rows.get("Rust", {}).get("pipelined_ops_per_s")
    if pipelined:
        print(f"\nRust with auto-pipelining enabled (one client, 32 tasks): {pipelined:.0f} ops/s")
    rust = rows.get("Rust", {})
    if rust.get("raw_seq_ops_per_s"):
        print("\n| Client | Sequential ops/s | Mean ms | p50 ms | p99 ms | Concurrent ops/s |")
        print("| --- | ---: | ---: | ---: | ---: | ---: |")
        print(
            f"| walsy-cache | {rust['seq_ops_per_s']:.0f} | {rust['seq_mean_ms']:.3f} "
            f"| {rust['seq_p50_ms']:.3f} | {rust['seq_p99_ms']:.3f} "
            f"| {rust['conc_ops_per_s']:.0f} |"
        )
        print(
            f"| Raw HTTP | {rust['raw_seq_ops_per_s']:.0f} | {rust['raw_seq_mean_ms']:.3f} "
            f"| {rust['raw_seq_p50_ms']:.3f} | {rust['raw_seq_p99_ms']:.3f} "
            f"| {rust['raw_conc_ops_per_s']:.0f} |"
        )
        seq_cost = 100.0 * (rust["raw_seq_ops_per_s"] - rust["seq_ops_per_s"]) / rust["raw_seq_ops_per_s"]
        conc_cost = 100.0 * (rust["raw_conc_ops_per_s"] - rust["conc_ops_per_s"]) / rust["raw_conc_ops_per_s"]
        print(f"\nwalsy-cache overhead vs raw HTTP: {seq_cost:.1f}% sequential, {conc_cost:.1f}% concurrent")


if __name__ == "__main__":
    main()
