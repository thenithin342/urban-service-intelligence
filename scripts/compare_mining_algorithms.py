"""Compare Apriori and Spark FP-Growth on identical bounded real ZIP-week baskets.

Run run_member2_mining.py first. The fixed projection (256 baskets, 12 most
frequent items) bounds Apriori's candidate space to 4095 nonempty itemsets.
Timings include itemset materialization, exclude session/input preparation and
rules, and measure implementations on one host rather than pure algorithm speed.
"""

import hashlib
import json
import statistics
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pandas as pd
from pyspark.ml.fpm import FPGrowth

from src.evaluation.member2_config import write_json
from src.mining.apriori import frequent_itemsets
from src.utils.spark import get_spark


def main():
    receipt = ROOT / 'artifacts/member2/mining/algorithm_comparison.json'
    receipt.unlink(missing_ok=True)
    source = ROOT / 'artifacts/member2/mining/tables/baskets_week'
    frame = pd.read_parquet(source).sort_values(['period', 'incident_zip']).head(256)
    if frame.empty:
        raise ValueError('real baskets are required')
    popularity = Counter(item for basket in frame['items'] for item in set(basket))
    selected = sorted(popularity, key=lambda item: (-popularity[item], item))[:12]
    baskets = [sorted(set(basket).intersection(selected)) for basket in frame['items']]
    spark = get_spark('mining-comparison')
    try:
        data = spark.createDataFrame([(b,) for b in baskets], 'items array<string>').cache()
        data.count()
        times = {'apriori_python': [], 'fpgrowth_spark': []}
        for repeat in range(4):
            # Alternate ordering; both implementations get one discarded warmup.
            outputs = {}
            for algorithm in (list(times) if repeat % 2 == 0 else list(reversed(times))):
                started = time.perf_counter()
                if algorithm == 'apriori_python':
                    output = frequent_itemsets(baskets, 0.6)
                else:
                    model = FPGrowth(itemsCol='items', minSupport=0.6).fit(data)
                    output = {frozenset(row['items']): row['freq']
                              for row in model.freqItemsets.collect()}
                elapsed = time.perf_counter() - started
                outputs[algorithm] = output
                if repeat:
                    times[algorithm].append(elapsed)
            if outputs['apriori_python'] != outputs['fpgrowth_spark']:
                raise ValueError('Apriori and FP-Growth itemset frequencies differ')
        result = {
            'status': 'PASS', 'source': str(source.relative_to(ROOT)),
            'baskets': len(baskets), 'items': selected, 'min_support': 0.6,
            'input_sha256': hashlib.sha256(json.dumps(baskets).encode()).hexdigest(),
            'frequent_itemsets': len(output), 'support_parity': True,
            'measured_seconds': times,
            'median_seconds': {name: statistics.median(values) for name, values in times.items()},
            'spark_version': spark.version, 'python_version': sys.version,
            'scope': 'Local bounded itemset comparison; 1 warmup + 3 trials; no rule generation, '
                     'session startup or input preparation timed. Not a full-scale speed claim.',
        }
        write_json(receipt, result)
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
