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


if __name__ == "__main__":
    main()
