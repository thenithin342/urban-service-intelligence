"""Fit validation-only ensemble weights with a small genetic algorithm in PySpark."""
import argparse
import json
import random
from itertools import combinations_with_replacement
from pathlib import Path

from pyspark.sql import functions as F
from run_report_checks import get_spark

MODELS = ("seasonal_naive", "weekday_mean", "lr_scaled")
QUANTA = 20
SEED = 42
KEYS = ("forecast_origin", "target_date", "borough", "complaint_type", "horizon_days", "actual_count")


def weights(cuts):
    left, right = cuts
    return left / QUANTA, (right - left) / QUANTA, (QUANTA - right) / QUANTA


def evaluate(frame, candidates):
    choices = [
        (index, *weights(cuts))
        for index, cuts in enumerate(candidates)
    ]
    return evaluate_weights(frame, choices)


def evaluate_weights(frame, choices):
    weights_frame = frame.sparkSession.createDataFrame(choices, "i int, w0 double, w1 double, w2 double")
    error = F.abs(F.col("w0") * F.col(MODELS[0]) + F.col("w1") * F.col(MODELS[1]) +
                  F.col("w2") * F.col(MODELS[2]) - F.col("actual_count"))
    return {row.i: {"rows": row.rows, "mae": row.mae, "wape": row.wape}
            for row in (frame.crossJoin(F.broadcast(weights_frame)).groupBy("i").agg(
                F.count("*").alias("rows"), F.avg(error).alias("mae"),
                (F.sum(error) / F.sum("actual_count")).alias("wape")).collect())}


def evolve(validation):
    rng = random.Random(SEED)
    population = [(0, 0), (0, QUANTA), (QUANTA, QUANTA), (7, 14)]
    population += [tuple(sorted(rng.choices(range(QUANTA + 1), k=2))) for _ in range(8)]
    results = {}
    progress = []
    for generation in range(1, 11):
        novel = sorted(set(population).difference(results))
        results.update({cuts: scores for i, scores in evaluate(validation, novel).items()
                        for cuts in [novel[i]]} if novel else {})
        population.sort(key=lambda cuts: (results[cuts]["mae"], cuts))
        best = population[0]
        progress.append({"generation": generation, "cuts": list(best), "mae": results[best]["mae"],
                         "candidates_evaluated": len(results)})
        if generation == 10:
            break
        next_population = population[:2]
        while len(next_population) < len(population):
            parents = [min(rng.sample(population, 3), key=lambda cuts: (results[cuts]["mae"], cuts))
                       for _ in range(2)]
            child = [parents[0][0], parents[1][1]]
            for index in range(2):
                if rng.random() < 0.3:
                    child[index] = max(0, min(QUANTA, child[index] + rng.choice([-3, -2, -1, 1, 2, 3])))
            next_population.append(tuple(sorted(child)))
        population = next_population
    return best, progress, results


def read_rows(root, spark, split, expected_rows):
    forecasts = spark.read.parquet(str(root / "artifacts/member1/demand_categories/predictions"))
    forecasts = forecasts.where((F.col("split") == split) & F.col("model").isin(*MODELS))
    rows = (forecasts.groupBy(*KEYS).pivot("model", list(MODELS))
            .agg(F.first("predicted_count")).cache())
    if rows.count() != expected_rows or forecasts.count() != expected_rows * len(MODELS) or rows.na.drop().count() != expected_rows:
        raise ValueError(f"The {split} predictions do not align one-to-one")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    spark = get_spark("asbd-report-genetic-ensemble")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        validation = read_rows(args.root, spark, "validation", 1176)
        best, progress, _results = evolve(validation)
        grid = list(combinations_with_replacement(range(QUANTA + 1), 2))
        all_val = evaluate(validation, grid)
        best_grid = min(all_val, key=lambda i: (all_val[i]["mae"], grid[i]))
        test = read_rows(args.root, spark, "test", 1323)
        controls = [("genetic", weights(best)), ("equal", (1/3, 1/3, 1/3)),
                    ("seasonal_naive", (1., 0., 0.)), ("weekday_mean", (0., 1., 0.)), ("lr_scaled", (0., 0., 1.))]
        indexed = [(index, *w) for index, (_, w) in enumerate(controls)]
        output = {"spark": spark.version, "models": MODELS, "seed": SEED, "weights": weights(best),
                  "trace": progress, "grid_size": len(grid), "grid_validation_best": all_val[best_grid],
                  "grid_best_weights": weights(grid[best_grid]),
                  "validation": {controls[i][0]: r for i, r in evaluate_weights(validation, indexed).items()},
                  "test": {controls[i][0]: r for i, r in evaluate_weights(test, indexed).items()}}
        args.output.write_text(json.dumps(output, indent=2, allow_nan=False), encoding="utf-8")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
