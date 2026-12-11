"""Fit and evaluate the PA-S3 logistic regression inside the Spark container."""

import argparse
import json
from functools import reduce
from math import floor
from operator import or_
from pathlib import Path

from pyspark import StorageLevel
from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F

from pa_s3.artifacts import latest, publish, write_json
from pa_s3.forecast import forecast_report


FEATURES = ("recency_days", "active_days", "sessions", "views", "carts", "purchases", "purchase_value")
CAMPAIGN_SHARE = 0.10
FALSE_POSITIVE_COST = 1
FALSE_NEGATIVE_COST = 5


def read_split(spark, snapshot, split, cutoff, candidate_days):
    data = spark.read.parquet(str(snapshot / f"{split}.parquet")).select(
        "user_key", "snapshot_date",
        *(F.col(feature).cast("double").alias(feature) for feature in FEATURES),
        F.col("churn_30d").cast("double").alias("label"),
    ).persist(StorageLevel.MEMORY_AND_DISK)
    invalid_feature = reduce(or_, (
        F.col(feature).isNull() | F.isnan(feature) | (F.col(feature) < 0)
        | (F.col(feature) == float("inf"))
        for feature in FEATURES
    ))
    invalid = (
        F.col("user_key").isNull() | ~F.col("snapshot_date").eqNullSafe(F.lit(cutoff).cast("date"))
        | F.col("label").isNull() | ~F.col("label").isin(0, 1)
        | (F.col("recency_days") > candidate_days) | invalid_feature
    )
    stats = data.agg(
        F.count("*").alias("rows"),
        F.countDistinct("user_key").alias("unique_users"),
        F.sum("label").alias("positives"),
        F.sum(F.when(invalid, 1).otherwise(0)).alias("invalid"),
    ).first()
    size = stats.rows
    if not size or stats.invalid or stats.unique_users != size or not 0 < stats.positives < size:
        raise ValueError(f"{split}: выборка не прошла проверку: {stats}")
    return data, {"cutoff": cutoff, "rows": size, "positives": int(stats.positives),
                  "churn_rate": stats.positives / size}


def confusion(rows, positives, selected, true_positive):
    false_positive = selected - true_positive
    false_negative = positives - true_positive
    return {
        "tp": true_positive, "fp": false_positive, "fn": false_negative,
        "tn": rows - positives - false_positive, "selected": selected,
        "precision": true_positive / selected if selected else None,
        "recall": true_positive / positives,
        "example_cost": FALSE_POSITIVE_COST * false_positive + FALSE_NEGATIVE_COST * false_negative,
    }


def take_top(data, score, size):
    return data.orderBy(F.desc(score), F.asc("user_key")).limit(size)


def count_selected(data):
    row = data.agg(F.count("*").alias("n"), F.sum("label").alias("positives")).first()
    return row.n, int(row.positives or 0)


def probability_frame(model, data):
    positive_probability = F.udf(lambda vector: float(vector[1]), "double")
    return model.transform(data).select(
        "user_key", "label", "recency_days", positive_probability("probability").alias("score")
    )


def train_and_evaluate(spark, snapshot, manifest, run):
    frames, stats = {}, {}
    for split, cutoff in manifest["cutoffs"].items():
        frames[split], stats[split] = read_split(spark, snapshot, split, cutoff, manifest["candidate_days"])
        print(f"{split}: {stats[split]}", flush=True)

    pipeline = Pipeline(stages=[
        VectorAssembler(inputCols=list(FEATURES), outputCol="features_raw"),
        StandardScaler(inputCol="features_raw", outputCol="features", withMean=True, withStd=True),
        LogisticRegression(labelCol="label", featuresCol="features", standardization=False,
                           maxIter=50, regParam=0.01, elasticNetParam=0.0),
    ])
    model = pipeline.fit(frames["train"])

    validation = probability_frame(model, frames["validation"])
    validation_budget = floor(CAMPAIGN_SHARE * stats["validation"]["rows"])
    threshold = take_top(validation, "score", validation_budget).agg(F.min("score")).first()[0]
    if threshold is None:
        raise ValueError("Недостаточно наблюдений для выбора порога кампании.")

    test = probability_frame(model, frames["test"]).persist(StorageLevel.MEMORY_AND_DISK)
    rows, positives = stats["test"]["rows"], stats["test"]["positives"]
    test_budget = floor(CAMPAIGN_SHARE * rows)
    selected, tp = count_selected(take_top(test.where(F.col("score") >= threshold), "score", test_budget))
    recency_selected, recency_tp = count_selected(take_top(test, "recency_days", selected))

    train_rate = stats["train"]["churn_rate"]
    majority_positive = train_rate > 0.5
    evaluator = BinaryClassificationEvaluator(labelCol="label", metricName="areaUnderROC", numBins=0)
    methods = {
        "majority": {"roc_auc": 0.5, **confusion(rows, positives,
                     rows if majority_positive else 0, positives if majority_positive else 0)},
        "recency": {"roc_auc": evaluator.setRawPredictionCol("recency_days").evaluate(test),
                    **confusion(rows, positives, recency_selected, recency_tp)},
        "logistic": {"roc_auc": evaluator.setRawPredictionCol("score").evaluate(test),
                     **confusion(rows, positives, selected, tp)},
    }

    calibration = [
        row.asDict() for row in test.withColumn("bin", F.least(F.floor(F.col("score") * 10), F.lit(9)))
        .groupBy("bin").agg(
            F.count("*").alias("rows"),
            F.avg("score").alias("mean_prediction"),
            F.avg("label").alias("actual_rate"),
        ).orderBy("bin").collect()
    ]
    brier = test.agg(
        F.avg((F.col("score") - F.col("label")) ** 2).alias("logistic"),
        F.avg((F.lit(train_rate) - F.col("label")) ** 2).alias("constant"),
    ).first().asDict()
    test.unpersist()
    for frame in frames.values():
        frame.unpersist()

    coefficients = dict(zip(FEATURES, map(float, model.stages[-1].coefficients)))
    model.write().save(str(run / "model"))
    return {
        "splits": stats,
        "methods": methods,
        "threshold": threshold,
        "validation_budget": validation_budget,
        "test_budget": test_budget,
        "campaign_share": CAMPAIGN_SHARE,
        "majority_class": int(majority_positive),
        "false_positive_cost": FALSE_POSITIVE_COST,
        "false_negative_cost": FALSE_NEGATIVE_COST,
        "brier": brier,
        "calibration": calibration,
        "coefficients": coefficients,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    snapshot = latest(args.input)
    manifest = json.loads((snapshot / "manifest.json").read_text(encoding="utf-8"))
    gmv = forecast_report(snapshot / "gmv.csv", manifest)
    spark = SparkSession.builder.appName("PA-S3 Churn").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    try:
        with publish(args.output) as run:
            churn = train_and_evaluate(spark, snapshot, manifest, run)
            write_json(run / "report.json", {
                "run_id": run.name,
                "input": manifest,
                "spark_version": spark.version,
                "churn": churn,
                "gmv": gmv,
            })
        print(f"Готов отчёт {run.name} по выгрузке {snapshot.name}", flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
