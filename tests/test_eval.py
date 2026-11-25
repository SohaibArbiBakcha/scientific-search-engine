"""Tests des calculs d'évaluation (vote majoritaire, P@5, percentile)."""
from src.eval.benchmark_latency import percentile
from src.eval.benchmark_precision import majority, precision_at_5


def test_majority():
    assert majority([1, 1, 0]) == 1 and majority([1, 0, 0]) == 0


def test_precision_missing_ranks_count_zero():
    assert precision_at_5(["a", "b"], {"a", "b"}) == 0.4


def test_percentile_nearest_rank():
    values = list(range(1, 101))
    assert percentile(values, 50) == 50 and percentile(values, 95) == 95
