from datetime import timedelta
from uuid import uuid4

from pyspark.ml.feature import StringIndexer
from pyspark.ml.recommendation import ALS
from pyspark.sql import functions as F

from config.database import connect, now, processing_log
from config.settings import directory
from machine_learning.evaluation import exclude_purchased, ranking
from pipelines.dataframe_processing import current_facts


def feedback(facts):
    return facts.groupBy("user", "item").agg(F.sum("quantity").cast("float").alias("strength"))


def fit(frame):
    return ALS(userCol="user", itemCol="item", ratingCol="strength", implicitPrefs=True,
               coldStartStrategy="drop", seed=17, rank=8, alpha=10, regParam=.15,
               maxIter=8, numUserBlocks=4, numItemBlocks=4).fit(frame)


def candidates(model, seen, k):
    max_history = seen.groupBy("user").count().agg(F.max("count")).first()[0] or 0
    pool = min(model.itemFactors.count(), k + min(max_history, 200))
    ranked = model.recommendForAllUsers(pool).select("user", F.explode("recommendations").alias("rec"))
    return exclude_purchased(ranked.select("user", F.col("rec.item").alias("item"),
                                            F.col("rec.rating").alias("score")), seen, k)


def train(k=10):
    if k not in (5, 10):
        raise ValueError("Choisissez 5 ou 10 recommandations.")
    with processing_log("MLlib ALS implicite") as stats:
        source = current_facts().where("status='completed' AND quantity>0 AND customer_id IS NOT NULL")
        first, last = source.agg(F.min("order_date"), F.max("order_date")).first()
        if first is None or (last - first).days < 3:
            raise ValueError("Il faut des achats identifiés sur au moins quatre jours.")
        cutoff = first + timedelta(seconds=(last - first).total_seconds() * .8)
        user_index = StringIndexer(inputCol="customer_id", outputCol="user_idx", stringOrderType="alphabetAsc").fit(source)
        item_index = StringIndexer(inputCol="product_id", outputCol="item_idx", stringOrderType="alphabetAsc").fit(source)
        indexed = (item_index.transform(user_index.transform(source)).withColumn("user", F.col("user_idx").cast("int"))
                   .withColumn("item", F.col("item_idx").cast("int"))
                   .select("user", "item", "quantity", "order_date").persist())
        train_set = feedback(indexed.where(F.col("order_date") < cutoff)).persist()
        all_feedback = feedback(indexed).persist()
        try:
            if not train_set.take(1):
                raise ValueError("Aucun achat dans l'échantillon chronologique d'entraînement.")
            test = (indexed.where(F.col("order_date") >= cutoff).select("user", "item").distinct()
                    .join(train_set.select("user", "item"), ["user", "item"], "left_anti"))
            test_model = fit(train_set)
            metrics = ranking(candidates(test_model, train_set, k), test, k, test_model.itemFactors.count())
            model = fit(all_feedback)
            version = uuid4().hex
            base = directory("models", "recommendations", version)
            model.write().save((base / "als").as_posix())
            user_index.write().save((base / "users").as_posix())
            item_index.write().save((base / "products").as_posix())
            recommended = candidates(model, all_feedback, 10)
            recommended.write.parquet((base / "results").as_posix())
            results = recommended.sparkSession.read.parquet((base / "results").as_posix())
            users, items = user_index.labels, item_index.labels
            with connect() as db:
                db.many("INSERT INTO recommendations VALUES (?,?,?,?,?,?,?)",
                        ((uuid4().hex, users[row.user], items[row.item], float(row.score), row["rank"], now(), version)
                         for row in results.toLocalIterator()))
                db.set_meta("recommendations_version", version)
            stats.update(metrics, records=results.count(), version=version, cutoff=cutoff)
        finally:
            train_set.unpersist()
            all_feedback.unpersist()
            indexed.unpersist()
    return stats


def for_customer(customer_id, limit):
    with connect() as db:
        version = db.meta("recommendations_version")
        frame = db.frame("""
            SELECT r.recommendation_rank AS rang,p.product_id,p.product_name,r.recommendation_score AS score
            FROM recommendations r JOIN products p ON p.product_id=r.product_id
            WHERE r.customer_id=? AND r.model_version=? ORDER BY r.recommendation_rank LIMIT ?
        """, (customer_id, version, limit))
        if not frame.empty:
            return frame, "ALS implicite"
        return db.frame("""
            SELECT p.product_id,p.product_name,SUM(i.quantity) AS score
            FROM order_items i JOIN orders o ON o.order_id=i.order_id JOIN products p ON p.product_id=i.product_id
            WHERE o.status='completed' AND i.quantity>0 AND NOT EXISTS (
                SELECT 1 FROM order_items hi JOIN orders ho ON ho.order_id=hi.order_id
                WHERE ho.customer_id=? AND ho.status='completed' AND hi.quantity>0 AND hi.product_id=p.product_id)
            GROUP BY p.product_id,p.product_name ORDER BY score DESC,p.product_id LIMIT ?
        """, (customer_id, limit)), "Popularité (quantités vendues)"
