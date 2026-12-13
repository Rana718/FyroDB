#!/usr/bin/env bash
# ==============================================================================
# FyroDB 10M+ QPS High-Performance Benchmark Runner
# ==============================================================================
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${1:-all}"

echo "=========================================================================="
echo "          🚀 FYRODB EXTREME THROUGHPUT BENCHMARK (10M+ QPS)              "
echo "=========================================================================="

case "$TARGET" in
    10m|10M|"2core"|"2workers"|all|ALL)
        echo -e "\n🔥 Running 10M+ QPS Benchmark on EXACTLY 2 WORKERS..."
        cargo test --release --test two_worker_bench -- --nocapture
        ;;
    *)
        echo "Usage: $0 [10m | all]"
        exit 1
        ;;
esac

echo -e "\n✅ Benchmark run completed successfully!"
