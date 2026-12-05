"""Run the ASBD report's seasonal forecasting and larger mining checks."""
import argparse
import hashlib
import json
import math
import time
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.fpm import FPGrowth
from pyspark.ml.regression import DecisionTreeRegressor
from pyspark.sql import functions as F
from run_report_checks import a_close, closed_reference, demand, get_spark


def annual(spark, directory):
    coverage = json.loads((directory / "model_manifest.json").read_text())["coverage"]
    if (coverage["start"], coverage["end"], coverage["rows"]) != ("2023-12-01", "2024-11-30", 3414638):
        raise ValueError("Expected the audited one-year demand inputs")
    features = spark.read.parquet(str(directory / "features")).cache()
    forecasts = spark.read.parquet(str(directory / "predictions"))
    models = ("seasonal_naive", "weekday_mean", "random_forest", "lr_scaled")
    keys = ["forecast_origin", "target_date", "borough", "complaint_type", "horizon_days", "actual_count"]
    splits = (("validation", "2024-06-30", "2024-08-31", 1176),
              ("test", "2024-08-31", "2024-11-30", 1911))
    trial_scores, scored = {}, []
    selected = 3
    for split, cutoff, end, expected in splits:
        train = demand.training_rows(features, cutoff).withColumn("label", F.col("actual_count").cast("double")).cache()
        evaluate = demand.evaluation_rows(features, cutoff, end, 7).cache()
        saved = forecasts.where(F.col("split") == split)
        matched = saved.where(F.col("model") == "seasonal_naive")
        if evaluate.count() != expected or evaluate.select(*keys).exceptAll(matched.select(*keys)).count() or (
                matched.select(*keys).exceptAll(evaluate.select(*keys)).count()):
            raise ValueError("The annual baseline and decision tree must use identical rows.")
        candidates = {}
        for depth in (3, 5, 8) if split == "validation" else (selected,):
            stages = demand.pipeline("random_forest", 42).getStages()[:-1]
            fit = Pipeline(stages=[*stages, DecisionTreeRegressor(featuresCol="assembled", labelCol="label", predictionCol="raw_prediction", maxDepth=depth, minInstancesPerNode=10, seed=42)]).fit(train)
            candidates[depth] = demand.predict(evaluate, "decision_tree", fit, cutoff, split).localCheckpoint(eager=True)
            if split == "validation":
                trial_scores[depth] = demand.error_metrics(candidates[depth], ["model"]).first()["mae"]
        if split == "validation":
            selected = min(trial_scores, key=lambda depth: (trial_scores[depth], depth))
        scored.append(saved.where(F.col("model").isin(*models)).unionByName(candidates[selected]).localCheckpoint(eager=True))
        train.unpersist()
        evaluate.unpersist()
    results = scored[0].unionByName(scored[1]).cache()
    return {
        "source_rows": coverage["rows"], "coverage": [coverage["start"], coverage["end"]],
        "fit_cutoffs": {split: cutoff for split, cutoff, *_ in splits},
        "evaluation_end": {split: end for split, _, end, _ in splits},
        "selected_depth": selected, "trial_mae": trial_scores,
        "overall": [r.asDict() for r in demand.error_metrics(results, ["split", "model"]).sort("split", "model").collect()],
        "autumn_months": [r.asDict() for r in demand.error_metrics(
            results.where("split = 'test'").withColumn("month", F.date_format("target_date", "yyyy-MM")),
            ["month", "model"]).sort("month", "model").collect()],
    }


def broader(spark, root):
    source = spark.read.parquet(str(root / "artifacts/member2/mining/tables/baskets_week")).select("items")
    ranked = [r.item for r in source.select(F.explode("items").alias("item")).groupBy("item").count()
              .orderBy(F.desc("count"), "item").limit(16).collect()]
    runs = []
    for size, support in [(12, .70), (16, .70), (16, .60)]:
        items = sorted(ranked[:size])
        baskets = source.select(F.array_intersect("items", F.array(*map(F.lit, items))).alias("items")).cache()
        try:
            n = baskets.count()
            start = time.perf_counter()
            results, levels = a_close(spark, baskets, items, math.ceil(support * n), n)
            aclose_secs = time.perf_counter() - start
            start = time.perf_counter()
            frequents = {tuple(sorted(row.items)): row.freq for row in
                         FPGrowth(itemsCol="items", minSupport=support).fit(baskets).freqItemsets.collect()}
            reference = closed_reference(frequents)
            ref_secs = time.perf_counter() - start
            if results != reference:
                raise ValueError(f"Reference disagrees for top {size}, support {support}")
            runs.append({"size": size, "support": support, "baskets": n, "items": items, "frequent": len(frequents),
                         "closed": len(results), "candidate_rows": sum(r["candidates"] for r in levels),
                         "aclose_seconds": aclose_secs, "reference_seconds": ref_secs, "parity": True})
            print(f"Verified top {size}, support {support:.2f}, {len(reference)} closed sets", flush=True)
        finally:
            baskets.unpersist()
    return {"runs": runs}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--annual", type=Path, required=True, help="Audited annual demand output directory")
    parser.add_argument("--winter", type=Path, required=True, help="Audited winter artifact root")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    spark = get_spark("asbd-extended-evaluation")
    spark.sparkContext.setLogLevel("ERROR")
    tasks = [("annual", annual, args.annual), ("broader-mining", broader, args.winter)]
    try:
        for name, func, directory in tasks:
            result = func(spark, directory.resolve())
            result["spark"] = spark.version
            result["runner_sha256"] = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()
            (args.output / f"{name}.json").write_text(json.dumps(result, indent=2, allow_nan=False), encoding="utf-8")
            print(f"Verified {name}", flush=True)
            spark.catalog.clearCache()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
