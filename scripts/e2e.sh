#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
cargo test --all-targets
cargo test --example cache_server tests_e2e_rest::suite::language_clients_against_real_server -- --exact --nocapture
