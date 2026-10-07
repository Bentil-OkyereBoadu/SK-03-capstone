"""Quality-gate rules for one fincore trading day.

The Spark job writes these counts to
``s3://fincore-processed/portfolio_pnl/dt=YYYY-MM-DD/YYYY-MM-DD_metrics.json``.
``unresolvable_pnl_count`` in that file is the pnl_unresolvable_count the
gate compares. reject_rate is rejected rows divided by total rows, using
``total_trade_count`` and ``clean_trade_count`` so a row that breaks more
than one rule is counted once.
"""

from __future__ import annotations

REJECT_RATE_LIMIT = 0.02
UNRESOLVABLE_LIMIT = 100


def reject_rate(metrics: dict) -> float:
    total = int(metrics.get("total_trade_count") or 0)
    clean = int(metrics.get("clean_trade_count") or 0)
    if total <= 0:
        return 1.0
    rejected = max(total - clean, 0)
    return rejected / total


def pnl_unresolvable_count(metrics: dict) -> int:
    if metrics.get("pnl_unresolvable_count") is not None:
        return int(metrics["pnl_unresolvable_count"])
    return int(metrics.get("unresolvable_pnl_count") or 0)


def quality_passes(metrics: dict) -> bool:
    return (
        reject_rate(metrics) < REJECT_RATE_LIMIT
        and pnl_unresolvable_count(metrics) < UNRESOLVABLE_LIMIT
    )


def quality_summary(metrics: dict) -> str:
    rate = reject_rate(metrics)
    unresolved = pnl_unresolvable_count(metrics)
    passed = quality_passes(metrics)
    rules = metrics.get("rejection_count_per_rule") or {}
    rule_text = ", ".join(f"{name}={count}" for name, count in rules.items()) or "none"
    verdict = "PASS" if passed else "FAIL"
    ending = "" if passed else " Run aborted."
    return (
        f"Quality gate {verdict} for {metrics.get('trade_date')}: "
        f"reject_rate={rate:.2%} (limit < {REJECT_RATE_LIMIT:.0%}), "
        f"pnl_unresolvable_count={unresolved} (limit < {UNRESOLVABLE_LIMIT}), "
        f"clean_trade_count={metrics.get('clean_trade_count')}, "
        f"total_trade_count={metrics.get('total_trade_count')}, "
        f"total_realized_pnl_usd={metrics.get('total_realized_pnl_usd')}, "
        f"rejections=[{rule_text}].{ending}"
    )
