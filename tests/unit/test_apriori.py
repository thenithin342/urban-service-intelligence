import pytest

from src.evaluation.mining_eval import brute_force_itemsets
from src.mining.apriori import frequent_itemsets


def test_apriori_matches_exhaustive_supports_and_deduplicates_items():
    baskets = [['A', 'A', 'B', 'C'], ['A', 'B'], ['A', 'C'], ['B', 'C'], ['A', 'B']]
    assert frequent_itemsets(baskets, 0.4) == brute_force_itemsets(baskets, 0.4)
    assert frequent_itemsets(baskets, 1.0) == {}
    assert frequent_itemsets([], 0.5) == {}


def test_apriori_keeps_long_frequent_itemsets():
    items = list('ABCDEFG')
    result = frequent_itemsets([items, items, ['A']], 2 / 3)
    assert result[frozenset(items)] == 2
    assert len(result) == 127


def test_failed_comparison_clears_previous_pass(tmp_path, monkeypatch):
    from scripts import compare_mining_algorithms as comparison

    receipt = tmp_path / 'artifacts/member2/mining/algorithm_comparison.json'
    receipt.parent.mkdir(parents=True)
    receipt.write_text('{"status": "PASS"}')
    monkeypatch.setattr(comparison, 'ROOT', tmp_path)
    with pytest.raises(FileNotFoundError):
        comparison.main()
    assert not receipt.exists()
