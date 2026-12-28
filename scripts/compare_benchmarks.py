import glob
import json
import statistics
import sys


def format_rate(rate):
    if rate >= 1e9:
        return f"{rate / 1e9:.2f}B ops/s"
    elif rate >= 1e6:
        return f"{rate / 1e6:.2f}M ops/s"
    elif rate >= 1e3:
        return f"{rate / 1e3:.1f}k ops/s"
    else:
        return f"{rate:.0f} ops/s"


def load(pattern):
    """Every measured rate by label, and the number of files that `pattern` names."""
    rates = {}
    files = sorted(glob.glob(pattern))
    for path in files:
        with open(path, encoding="utf-8") as f:
            for item in json.load(f).get("throughput", []):
                rates.setdefault(item["label"], []).append(item.get("ops_per_sec", 0.0))
    return rates, len(files)


def middle_half(rates):
    if len(rates) < 4:
        return min(rates), max(rates)
    low, _, high = statistics.quantiles(rates, n=4)
    return low, high


def main():
    if len(sys.argv) < 3:
        sys.exit(1)

    base_path = sys.argv[1]
    pr_path = sys.argv[2]
    base_name = sys.argv[3] if len(sys.argv) > 3 else "Base"
    pr_name = sys.argv[4] if len(sys.argv) > 4 else "PR"

    base_map, base_rounds = load(base_path)
    pr_map, pr_rounds = load(pr_path)

    all_labels = list(dict.fromkeys([*pr_map, *base_map]))

    lines = []
    lines.append("### ⚡ FyroDB Automated Benchmark Comparison")
    lines.append("")
    lines.append(f"Performance comparison of **`{pr_name}`** against base branch **`{base_name}`**, "
                 f"median of {pr_rounds} and {base_rounds} alternating runs. Only differences of 5% or more, "
                 "and larger than those between runs of one build, are marked:")
    lines.append("")
    lines.append(f"| Workload | Base (`{base_name}`) | PR (`{pr_name}`) | Delta | Status |")
    lines.append("| :--- | :--- | :--- | :--- | :---: |")

    gains = 0
    neutral = 0
    regressions = 0

    for label in all_labels:
        base, pr = base_map.get(label), pr_map.get(label)
        b_val = statistics.median(base) if base else None
        p_val = statistics.median(pr) if pr else None
        if b_val is not None and p_val is not None:
            pct = ((p_val - b_val) / b_val) * 100.0 if b_val > 0 else 0.0
            # A difference counts if it is larger than that between runs of one build.
            separate = middle_half(pr)[0] > middle_half(base)[1] or middle_half(pr)[1] < middle_half(base)[0]
            if separate and pct >= 5.0:
                badge = "🚀"
                delta_str = f"+{pct:.2f}%"
                gains += 1
            elif separate and pct <= -5.0:
                badge = "⚠️"
                delta_str = f"{pct:.2f}%"
                regressions += 1
            else:
                badge = "➖"
                delta_str = f"{pct:+.2f}%"
                neutral += 1
            lines.append(f"| **{label}** | {format_rate(b_val)} | {format_rate(p_val)} | {delta_str} | {badge} |")
        elif p_val is not None:
            lines.append(f"| **{label}** | *N/A* | {format_rate(p_val)} | *new* | 🆕 |")
        else:
            lines.append(f"| **{label}** | {format_rate(b_val)} | *N/A* | *removed* | ❌ |")

    lines.append("")
    lines.append(f"> **Summary:** 🚀 **{gains}** improvements | ➖ **{neutral}** steady | ⚠️ **{regressions}** regressions")

    print("\n".join(lines))


if __name__ == "__main__":
    main()
