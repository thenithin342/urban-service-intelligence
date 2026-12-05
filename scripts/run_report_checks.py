"""Measure the supplementary report comparisons on the audited winter artifacts."""
import argparse
import hashlib
import json
import math
import subprocess
import sys
import time
from itertools import combinations
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import NaiveBayes
from pyspark.ml.clustering import BisectingKMeans, KMeans
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.functions import array_to_vector, vector_to_array
from pyspark.ml.regression import DecisionTreeRegressor
from pyspark.sql import functions as F
from sklearn.metrics import adjusted_rand_score

REPO = Path.cwd()
sys.path.insert(0, str(REPO))
sys.path.insert(0, str(REPO / "scripts"))

from run_end_semester import a_close, closed_reference

from src.analytics.clustering import build_variant
from src.modeling import demand, resolution
from src.utils.spark import get_spark


def forecasting(spark, root):
    directory = root / "artifacts/member1/demand_categories"
    manifest = json.loads((directory / "model_manifest.json").read_text())
    features = spark.read.parquet(str(directory / "features")).cache()
    baseline = spark.read.parquet(str(directory / "predictions"))
    keys = ["forecast_origin", "target_date", "borough", "complaint_type", "horizon_days", "actual_count"]
    models = ["seasonal_naive", "weekday_mean", "random_forest"]
    assert manifest["coverage"]["category_selection_cutoff"] == "2024-01-31"
    trials = {}
    results = []
    depths = [3, 5, 8]
    selected = depths[0]
    for split, cutoff, end in [("validation", "2024-01-31", "2024-02-14"),
                                ("test", "2024-02-14", "2024-02-29")]:
        train = demand.training_rows(features, cutoff).withColumn("label", F.col("actual_count").cast("double")).cache()
        evaluate = demand.evaluation_rows(features, cutoff, end, manifest["origin_step_days"]).cache()
        saved = baseline.where((F.col("split") == split) & (F.col("model") == "seasonal_naive"))
        if evaluate.select(*keys).exceptAll(saved.select(*keys)).count() or saved.select(*keys).exceptAll(evaluate.select(*keys)).count():
            raise ValueError("Forecast rows or labels differ from the archived split")
        split_results = baseline.where((F.col("split") == split) & F.col("model").isin(*models))
        validation_predictions = {}
        for depth in depths if split == "validation" else [selected]:
            stages = demand.pipeline("random_forest", 42).getStages()[:-1]
            pipeline = Pipeline(stages=[*stages, DecisionTreeRegressor(featuresCol="assembled", labelCol="label", predictionCol="raw_prediction", maxDepth=depth, minInstancesPerNode=10, seed=42)])
            fit = pipeline.fit(train)
            trial = demand.predict(evaluate, "decision_tree", fit, cutoff, split).localCheckpoint(eager=True)
            if split == "validation":
                trials[depth] = demand.error_metrics(trial, ["model"]).first()["mae"]
                validation_predictions[depth] = trial
            else:
                split_results = split_results.unionByName(trial)
        if split == "validation":
            selected = min(trials, key=lambda depth: (trials[depth], depth))
            split_results = split_results.unionByName(validation_predictions[selected])
        results.append(split_results.localCheckpoint(eager=True))
        train.unpersist()
        evaluate.unpersist()
    scores = results[0].unionByName(results[1]).cache()
    output = {"selected_depth": selected, "validation_depth_mae": trials}
    for name, group in [("overall", ["model", "split"]), ("horizon", ["model", "horizon_days"]),
                        ("category", ["model", "complaint_type"])]:
        data = scores if name == "overall" else scores.where("split = 'test'")
        output[name] = [r.asDict() for r in demand.error_metrics(data, group).orderBy(*group).collect()]
    return output


def closure(spark, root):
    cols = ["complaint_type", "agency", "borough", "weekday", "hour"]
    indexed = [name + "_index" for name in cols]
    binary = [name + "_binary" for name in cols]
    label = "closed_within_7d"
    raw = spark.read.parquet(str(root / "data/processed/member1_history"))
    frame = (resolution.add_closure_label_spark(raw).where(F.col("label_status") == resolution.ELIGIBLE)
             .select("unique_key", "created_day", F.col(label).cast("double").alias(label),
                     *(F.coalesce(F.col(name).cast("string"), F.lit("UNKNOWN")).alias(name) for name in cols)))
    model = Pipeline(stages=[
        StringIndexer(inputCols=cols, outputCols=indexed, handleInvalid="keep"),
        OneHotEncoder(inputCols=indexed, outputCols=binary, dropLast=False),
        VectorAssembler(inputCols=binary, outputCol="features"),
        NaiveBayes(labelCol=label, modelType="bernoulli", smoothing=1.0),
    ]).fit(frame.where("created_day < '2024-01-11'"))
    nb = model.transform(frame.where("created_day between '2024-02-01' and '2024-02-29'")).select(
        "unique_key", "created_day", label, vector_to_array("probability")[1].alias("p_naive_bayes"))
    old = spark.read.parquet(str(root / "artifacts/member2/resolution/predictions/test_predictions")).select(
        "unique_key", "created_day", F.col(label).cast("double").alias(label), "p_asof_category_rate")
    aligned = nb.join(old, ["unique_key", "created_day", label], "inner").cache()
    if aligned.count() != 240229 or nb.count() != aligned.count() or old.count() != aligned.count() \
            or aligned.select("unique_key").distinct().count() != aligned.count():
        raise ValueError("Closure prediction models must match on every unique request, date, and label")
    results = {}
    for score in ["p_naive_bayes", "p_asof_category_rate"]:
        bins = (aligned.withColumn("bin", F.least(F.floor(F.col(score) * 10), F.lit(9))).groupBy("bin")
                .agg(F.avg(score).alias("predicted"), F.avg(label).alias("observed"), F.count("*").alias("n"))
                .orderBy("bin").collect())
        _tn, fp, fn, tp = aligned.agg(*[
            F.sum(F.when((F.col(label) == target) & ((F.col(score) >= .5) == positive), 1).otherwise(0))
            for target, positive in [(0, False), (0, True), (1, False), (1, True)]]).first()
        results[score] = {
            "brier": aligned.select(F.avg(F.pow(F.col(score) - F.col(label), 2))).first()[0],
            "ece": sum(row.n * abs(row.predicted - row.observed) for row in bins) / aligned.count(),
            "precision": tp / (tp + fp), "recall": tp / (tp + fn),
            "calibration": [r.asDict() for r in bins],
            **{metric: BinaryClassificationEvaluator(labelCol=label, rawPredictionCol=score, metricName=metric)
               .evaluate(aligned) for metric in ["areaUnderPR", "areaUnderROC"]},
        }
    return {"rows": aligned.count(), "metrics": results}


def clustering(spark, root):
    grid = spark.read.parquet(str(root / "artifacts/member1/analytics/tables/spatial_grid_cells"))
    frame, feature_col = build_variant(grid.select("spatial_id", "x_m", "y_m", "complaint_count"),
                                       use_log=True, scale=True)
    shifted = F.transform(vector_to_array(feature_col), lambda value: value + F.lit(1.0))
    frame = frame.withColumn(feature_col, array_to_vector(shifted)).cache()
    assignments = {}
    ids = None
    seeds = [42, 43, 44, 45]
    for name, estimator in [("kmeans", KMeans), ("bisecting", BisectingKMeans)]:
        for k in [2, 4]:
            for seed in seeds:
                params = {"maxIter": 100} if name == "kmeans" else {}
                model = estimator(featuresCol=feature_col, k=k, seed=seed, **params).fit(frame)
                rows = model.transform(frame).select("spatial_id", "prediction").orderBy("spatial_id").collect()
                keys = [row.spatial_id for row in rows]
                if ids is None:
                    ids = keys
                if ids != keys or len(keys) != len(set(keys)):
                    raise ValueError("Grid assignments do not share the same unique cells")
                assignments[name, k, seed] = [row.prediction for row in rows]
    pairs = []
    for name in ["kmeans", "bisecting"]:
        for k in [2, 4]:
            for one, two in combinations(seeds, 2):
                r = adjusted_rand_score(assignments[name, k, one], assignments[name, k, two])
                pairs.append({"method": name, "k": k, "seed_a": one, "seed_b": two, "ari": float(r)})
    matched = [{"k": k, "seed": seed, "ari": float(adjusted_rand_score(
        assignments["kmeans", k, seed], assignments["bisecting", k, seed]))}
        for k in [2, 4] for seed in seeds]
    return {"cells": len(ids), "seeds": seeds, "pairs": pairs, "cross_method": matched}


def mining(spark, root):
    baskets = spark.read.parquet(str(root / "artifacts/member2/mining/tables/baskets_week")).select("items")
    items = sorted(row.item for row in baskets.select(F.explode("items").alias("item")).groupBy("item")
                   .count().orderBy(F.desc("count"), "item").limit(12).collect())
    baskets = baskets.select(F.array_intersect("items", F.array(*map(F.lit, items))).alias("items")).cache()
    n = baskets.count()
    rows = []
    for support in [.60, .70, .80]:
        for run in range(1, 4):
            def do_aclose():
                return a_close(spark, baskets, items, math.ceil(support * n), n)[0]

            def do_reference():
                frequent = {tuple(sorted(row.items)): row.freq for row in
                            FPGrowth(itemsCol="items", minSupport=support).fit(baskets).freqItemsets.collect()}
                return len(frequent), closed_reference(frequent)

            funcs = [("aclose", do_aclose), ("reference", do_reference)]
            receipt = {"threshold": support, "run": run}
            results = {}
            for name, func in funcs if run % 2 else reversed(funcs):
                start = time.perf_counter()
                results[name] = func()
                receipt[name + "_seconds"] = time.perf_counter() - start
            count, expected = results["reference"]
            if results["aclose"] != expected:
                raise ValueError(f"A-Close support mismatch at {support:.2f}")
            rows.append({**receipt, "frequent": count, "closed": len(expected), "parity": True})
            print(f"mining support={support:.2f} run={run} closed={len(expected)}", flush=True)
    return {"baskets": n, "categories": items, "runs": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--tasks", nargs="+", choices=["forecasting", "closure", "clustering", "mining"], required=True)
    args = parser.parse_args()
    args.out.mkdir(parents=True, exist_ok=True)
    spark = get_spark("asbd-report-review")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for task in args.tasks:
            print(f"starting {task}", flush=True)
            result = globals()[task](spark, args.root.resolve())
            result.update(spark=spark.version, base_revision=subprocess.check_output(
                ["git", "rev-parse", "HEAD"], text=True).strip(), runner_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest())
            (args.out / f"{task}.json").write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
            spark.catalog.clearCache()
            print(f"verified {task}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
