"""Level-wise Apriori for the bounded algorithm comparison, not raw 311 rows."""

from collections import Counter
from itertools import combinations
from math import ceil


def frequent_itemsets(baskets, min_support):
    if not 0 < min_support <= 1:
        raise ValueError('min_support must be in (0, 1]')
    baskets = [frozenset(b) for b in baskets]
    minimum = ceil(len(baskets) * min_support)
    counts = Counter(item for b in baskets for item in b)
    level = {(item,): count for item, count in counts.items() if count >= minimum}
    result = {}
    size = 2
    while level:
        result.update((frozenset(items), count) for items, count in level.items())
        previous = sorted(level)
        candidates = set()
        for left, right in combinations(previous, 2):
            if left[:-1] == right[:-1]:
                joined = (*left, right[-1])
                if all(subset in level for subset in combinations(joined, size - 1)):
                    candidates.add(joined)
        level = {}
        for items in candidates:
            key = frozenset(items)
            count = sum(key <= basket for basket in baskets)
            if count >= minimum:
                level[items] = count
        size += 1
    return result
