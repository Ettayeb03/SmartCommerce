from pyspark.sql import functions as F, Window


def regression(scored):
    row = scored.select(
        F.avg(F.abs(F.col("label") - F.col("prediction"))).alias("mae"),
        F.sqrt(F.avg(F.pow(F.col("label") - F.col("prediction"), 2))).alias("rmse"),
        F.try_divide(F.sum(F.abs(F.col("label") - F.col("prediction"))), F.sum(F.abs("label"))).alias("wape"),
        F.count("*").alias("n"),
    ).first()
    return row.asDict()


def ranking(predictions, truth, k, catalog_size):
    known = truth.select("user", "item").distinct()
    relevant = known.groupBy("user").agg(F.count("*").alias("relevant"))
    ranked = predictions.where(F.col("rank") <= k).join(known.withColumn("hit", F.lit(1)), ["user", "item"], "left")
    totals = ranked.groupBy("user").agg(
        F.sum(F.coalesce("hit", F.lit(0))).alias("hits"),
        F.sum(F.coalesce("hit", F.lit(0)) / F.log2(F.col("rank") + 1)).alias("dcg"),
    )
    ideal_curve = F.array(*[F.lit(sum(1 / __import__("math").log2(rank + 1) for rank in range(1, n + 1)))
                            for n in range(1, k + 1)])
    row = relevant.join(totals, "user", "left").fillna(0, ["hits", "dcg"]).select(
        F.avg(F.col("hits") / k).alias("precision"),
        F.avg(F.col("hits") / F.col("relevant")).alias("recall"),
        F.avg(F.col("dcg") / F.element_at(ideal_curve, F.least("relevant", F.lit(k)).cast("int"))).alias("ndcg"),
        F.count("*").alias("users"),
    ).first().asDict()
    row.update(k=k, coverage=ranked.select("item").distinct().count() / max(1, catalog_size))
    return row


def exclude_purchased(candidates, seen, k):
    order = Window.partitionBy("user").orderBy(F.desc("score"), "item")
    return (candidates.join(seen.select("user", "item").distinct(), ["user", "item"], "left_anti")
            .withColumn("rank", F.row_number().over(order)).where(F.col("rank") <= k))
