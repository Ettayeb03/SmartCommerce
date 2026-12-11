from datetime import timedelta
from uuid import uuid4

from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import GBTRegressor, LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F, Window

from config.database import connect, now, processing_log
from config.settings import directory
from machine_learning.evaluation import regression
from pipelines.dataframe_processing import current_facts

FEATURES = ["lag_1", "lag_7", "rolling_7", "rolling_28", "unit_price", "horizon", "weekday", "month"]


def daily_series(facts, field, key):
    subset = facts.where((F.col(field) == key) & (F.col("status") == "completed") & (F.col("quantity") > 0))
    daily = subset.groupBy(F.to_date("order_date").alias("day")).agg(
        F.sum("quantity").cast("double").alias("units"), F.avg("unit_price").cast("double").alias("observed_price"))
    first = daily.agg(F.min("day"), F.max("day")).first()[0]
    last = facts.select(F.max(F.to_date("order_date"))).first()[0]
    if first is None or (last - first).days < 48:
        raise ValueError("Au moins 49 jours d'historique sont requis pour cette série.")
    calendar = (facts.sparkSession.range(1).select(F.explode(F.sequence(F.lit(first), F.lit(last))).alias("day"))
                .join(daily, "day", "left").fillna(0.0, ["units"]))
    window = Window.orderBy("day")
    return (calendar.withColumn("unit_price", F.last("observed_price", ignorenulls=True).over(window))
            .withColumn("lag_1", F.col("units"))
            .withColumn("lag_7", F.lag("units", 6).over(window))
            .withColumn("rolling_7", F.avg("units").over(window.rowsBetween(-6, 0)))
            .withColumn("rolling_28", F.avg("units").over(window.rowsBetween(-27, 0)))
            .where(F.col("day") >= first + timedelta(days=27))), first, last


def feature_rows(series, horizon):
    horizons = series.sparkSession.range(1, horizon + 1).select(F.col("id").cast("int").alias("horizon"))
    records = (series.crossJoin(F.broadcast(horizons))
               .withColumn("target", F.date_add("day", F.col("horizon")))
               .withColumn("weekday", F.dayofweek("target")).withColumn("month", F.month("target")))
    return VectorAssembler(inputCols=FEATURES, outputCol="features").transform(records)


def estimators():
    return {
        "linéaire": LinearRegression(maxIter=35, regParam=.15),
        "random_forest": RandomForestRegressor(numTrees=30, maxDepth=5, seed=17),
        "gbt": GBTRegressor(maxIter=20, maxDepth=4, seed=17),
    }


def train(field, key, horizon=30):
    if field not in {"product_id", "category_id"} or horizon not in {7, 30}:
        raise ValueError("Série ou horizon invalide.")
    with processing_log("MLlib prévision de la demande") as stats:
        # Live events are generated at the current date. Mixing them with an archival
        # fixture would turn unobserved months into artificial zero sales.
        facts = current_facts().where("source <> 'stream-simulé'")
        series, first, last = daily_series(facts, field, key)
        cutoff = first + timedelta(days=round((last - first).days * .8))
        features = feature_rows(series, horizon)
        target = series.select(F.col("day").alias("target"), F.col("units").alias("label"))
        training = features.join(target, "target").where(F.col("target") < cutoff).persist()
        testing = features.join(target, "target").where(F.col("target") >= cutoff).persist()
        try:
            if training.count() < 20 or not testing.take(1):
                raise ValueError("Historique insuffisant après création des variables.")
            results = {"naïf": regression(testing.withColumn("prediction", F.col("lag_1")))}
            fitted = {}
            for name, estimator in estimators().items():
                model = estimator.fit(training)
                fitted[name] = model
                scored = model.transform(testing).withColumn("prediction", F.greatest(F.lit(0.), F.col("prediction")))
                results[name] = regression(scored)
            winner = min(results, key=lambda name: results[name]["mae"])
            version = uuid4().hex
            base = directory("models", "predictions", version)
            # Refit with all available labeled examples after holdout evaluation.
            full = training.unionByName(testing)
            future = features.where(F.col("day") == last)
            for name, estimator in estimators().items():
                model = estimator.fit(full)
                model.write().save((base / name).as_posix())
                if name == winner:
                    future = model.transform(future)
            if winner == "naïf":
                future = future.withColumn("prediction", F.col("lag_1"))
            result = future.select("target", F.greatest(F.lit(0.), F.col("prediction")).alias("prediction")).orderBy("target")
            result.write.parquet((base / "results").as_posix())
            stamp = now()
            with connect() as db:
                db.execute(f"DELETE FROM sales_predictions WHERE {field}=? AND horizon=?", (key,horizon))
                db.many("""INSERT INTO sales_predictions (prediction_id,product_id,category_id,prediction_date,
                        predicted_quantity,actual_quantity,model_name,generated_at,horizon) VALUES (?,?,?,?,?,?,?,?,?)""",
                        ((uuid4().hex, key if field == "product_id" else None, key if field == "category_id" else None,
                          str(row.target), row.prediction, None, winner, stamp, horizon) for row in result.collect()))
                db.set_meta(f"prediction_{field}_{key}_{horizon}", version)
            stats.update(records=horizon, level=field, key=key, horizon=horizon, winner=winner, metrics=results,
                         cutoff=cutoff, last_observation=last, version=version)
        finally:
            training.unpersist()
            testing.unpersist()
    return stats
