"""Run the course extensions against one audited winter artifact root."""

import argparse
import json
import math
import sys
import time
from itertools import combinations
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.ml import Pipeline
from pyspark.ml.classification import NaiveBayes
from pyspark.ml.clustering import BisectingKMeans
from pyspark.ml.evaluation import BinaryClassificationEvaluator, ClusteringEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.functions import array_to_vector, vector_to_array
from pyspark.sql import functions as F

from src.analytics.clustering import build_variant, evaluate_k
from src.modeling.resolution import ELIGIBLE, add_closure_label_spark
from src.utils.spark import get_spark


def closed_reference(frequent):
    """Keep frequent sets with no equally supported immediate superset."""
    nonclosed = {
        subset for items, support in frequent.items() if items
        for subset in combinations(items, len(items) - 1) if frequent.get(subset) == support
    }
    return {items: support for items, support in frequent.items() if items and items not in nonclosed}


def a_close(spark, baskets, items, minimum, n):
    """Count minimal generators levelwise and intersect their matching baskets in Spark."""
    closed = {}
    parents = {(): n}
    candidates = [()]
    levels = []
    while candidates:
        keys = spark.createDataFrame([(list(key),) for key in candidates], 'candidate array<string>')
        found = (baskets.join(F.broadcast(keys), F.size(F.array_except('candidate', 'items')) == 0)
                 .groupBy('candidate').agg(F.count('*').alias('support'), F.collect_list('items').alias('matches'))
                 .where(F.col('support') >= minimum).select(
                     'candidate', 'support',
                     F.expr('array_sort(aggregate(matches, element_at(matches, 1), (a, x) -> array_intersect(a, x)))')
                     .alias('closure'),
                 ).collect())
        generators = {}
        for row in found:
            key = tuple(row.candidate)
            if key and any(parents[subset] == row.support for subset in combinations(key, len(key) - 1)):
                continue
            generators[key] = row.support
            if row.closure:
                closed[tuple(row.closure)] = row.support
        levels.append({'length': len(candidates[0]), 'candidates': len(candidates), 'generators': len(generators)})
        parents = generators
        size = len(candidates[0]) + 1
        candidates = [key for key in combinations(items, size)
                      if all(subset in parents for subset in combinations(key, size - 1))] if parents else []
    return closed, levels


def mining(spark, root):
    baskets = spark.read.parquet(str(root / 'artifacts/member2/mining/tables/baskets_week')).select('items')
    items = sorted(row.item for row in baskets.select(F.explode('items').alias('item')).groupBy('item')
                   .count().orderBy(F.desc('count'), 'item').limit(12).collect())
    baskets = baskets.select(F.array_intersect('items', F.array(*map(F.lit, items))).alias('items')).cache()
    try:
        n = baskets.count()
        threshold = 0.6
        start = time.perf_counter()
        closed, levels = a_close(spark, baskets, items, math.ceil(threshold * n), n)
        a_close_seconds = time.perf_counter() - start
        start = time.perf_counter()
        frequent = {tuple(sorted(row.items)): row.freq for row in
                    FPGrowth(itemsCol='items', minSupport=threshold).fit(baskets).freqItemsets.collect()}
        reference = closed_reference(frequent)
        reference_seconds = time.perf_counter() - start
        if reference != closed:
            raise ValueError('A-Close and FP-Growth closed-set identities or support counts differ')
        examples = [{'items': key, 'count': count, 'support': count / n}
                    for key, count in sorted(closed.items(), key=lambda x: (-len(x[0]), -x[1], x[0]))[:5]]
        return {'baskets': n, 'universe': items, 'min_support': threshold, 'frequent': len(frequent),
                'closed': len(closed), 'parity': True, 'levels': levels, 'examples': examples,
                'seconds': {'a_close': a_close_seconds, 'fpgrowth_plus_closed_filter': reference_seconds}}
    finally:
        baskets.unpersist()


def closure(spark, root):
    fields = ['complaint_type', 'agency', 'borough', 'weekday', 'hour']
    indexed = [f'{name}_index' for name in fields]
    encoded = [f'{name}_binary' for name in fields]
    label = 'closed_within_7d'
    raw = spark.read.parquet(str(root / 'data/processed/member1_history'))
    frame = (add_closure_label_spark(raw).where(F.col('label_status') == ELIGIBLE)
             .select('unique_key', 'created_day', F.col(label).cast('double').alias(label),
                     *(F.coalesce(F.col(name).cast('string'), F.lit('UNKNOWN')).alias(name) for name in fields)))
    model = Pipeline(stages=[
        StringIndexer(inputCols=fields, outputCols=indexed, handleInvalid='keep'),
        OneHotEncoder(inputCols=indexed, outputCols=encoded, dropLast=False),
        VectorAssembler(inputCols=encoded, outputCol='features'),
        NaiveBayes(labelCol=label, modelType='bernoulli', smoothing=1.0),
    ]).fit(frame.where("created_day < '2024-01-11'"))
    result = {}
    for split, dates in {'validation': ('2024-01-18', '2024-01-24'),
                         'test': ('2024-02-01', '2024-02-29')}.items():
        scores = (model.transform(frame.where(F.col('created_day').between(*dates)))
                  .withColumn('p_close', vector_to_array('probability')[1]).cache())
        try:
            summary = scores.agg(F.count('*').alias('rows'), F.avg(label).alias('prevalence'),
                                 F.avg(F.pow(F.col('p_close') - F.col(label), 2)).alias('brier')).first().asDict()
            for metric in ('areaUnderPR', 'areaUnderROC'):
                evaluator = BinaryClassificationEvaluator(labelCol=label, rawPredictionCol='p_close', metricName=metric)
                summary[metric] = evaluator.evaluate(scores)
            result[split] = summary
            if split == 'test':
                if summary['rows'] != 240229:
                    raise ValueError('test cohort differs from the audited comparison')
                bins = scores.withColumn('bin', F.least(F.floor(F.col('p_close') * 10), F.lit(9)))
                result['calibration'] = [r.asDict() for r in bins.groupBy('bin').agg(
                    F.count('*').alias('rows'), F.avg('p_close').alias('predicted'),
                    F.avg(label).alias('observed')).orderBy('bin').collect()]
                result['examples'] = [r.asDict() for r in (
                    scores.where(F.col('p_close').between(0.65, 0.85)).orderBy('created_day', 'unique_key')
                    .select(*fields, F.col('created_day').cast('string'), 'p_close', label).limit(3).collect())]
        finally:
            scores.unpersist()
    result['features'] = fields
    return result


def clustering(spark, root):
    cells = (spark.read.parquet(str(root / 'artifacts/member1/analytics/tables/spatial_grid_cells'))
             .select('x_m', 'y_m', 'complaint_count'))
    frame, feature_col = build_variant(cells, use_log=True, scale=True)
    # Translating both models' inputs preserves distances and avoids a zero-norm split center.
    shifted = F.transform(vector_to_array(feature_col), lambda value: value + F.lit(1.0))
    frame = frame.withColumn(feature_col, array_to_vector(shifted)).cache()
    try:
        n = frame.count()
        evaluations = []
        for k in (2, 4):
            started = time.perf_counter()
            baseline_groups, baseline = evaluate_k(frame, feature_col, k, 42)
            baseline['sizes'] = [r['count'] for r in baseline_groups.groupBy('cluster').count().orderBy('count').collect()]
            baseline['seconds'] = time.perf_counter() - started
            for seed in (42, 43):
                started = time.perf_counter()
                model = BisectingKMeans(featuresCol=feature_col, predictionCol='cluster', k=k, seed=seed).fit(frame)
                groups = model.transform(frame)
                sizes = [row['count'] for row in groups.groupBy('cluster').count().orderBy('count').collect()]
                silhouette = ClusteringEvaluator(featuresCol=feature_col, predictionCol='cluster').evaluate(groups)
                evaluations.append({'k': k, 'seed': seed, 'silhouette': silhouette, 'sizes': sizes,
                                    'seconds': time.perf_counter() - started, 'baseline': baseline})
        return {'cells': n, 'evaluations': evaluations}
    finally:
        frame.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--artifact-root', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--task', choices=('mining', 'closure', 'clustering'), required=True)
    args = parser.parse_args()
    spark = get_spark(f'end-semester-{args.task}')
    try:
        result = {'spark': spark.version, **globals()[args.task](spark, args.artifact_root.resolve())}
        args.output.parent.mkdir(parents=True, exist_ok=True)
        temporary = args.output.with_suffix('.tmp')
        temporary.write_text(json.dumps(result, indent=2, allow_nan=False) + '\n', encoding='utf-8')
        temporary.replace(args.output)
        print(json.dumps(result, indent=2))
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
