from datetime import timedelta
from uuid import uuid4

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from config.database import connect, now, processing_log
from config.settings import directory
from pipelines.dataframe_processing import current_facts


def profiles(facts):
    purchases = facts.where("status='completed' AND quantity>0 AND customer_id IS NOT NULL")
    reference = purchases.select(F.max(F.to_date("order_date"))).first()[0]
    if reference is None:
        raise ValueError("Aucun achat associé à un client pour calculer les profils.")
    reference += timedelta(days=1)
    frame = purchases.groupBy("customer_id").agg(
        F.datediff(F.lit(reference), F.max(F.to_date("order_date"))).alias("recency"),
        F.countDistinct("order_id").alias("frequency"),
        F.sum("subtotal").cast("double").alias("monetary"),
    )
    return frame, reference


def describe_clusters(centers):
    remaining = {row.cluster_id: row for row in centers}
    labels = {}

    def assign(label, score):
        index = max(remaining, key=lambda key: (score(remaining[key]), -key))
        labels[index] = label
        del remaining[index]

    assign("VIP", lambda x: x.monetary)
    if remaining:
        assign("Inactifs", lambda x: x.recency)
    if remaining:
        assign("Fidèles", lambda x: x.frequency)
    if remaining:
        assign("Nouveaux", lambda x: -x.recency)
    labels.update({index: "Occasionnels" for index in remaining})
    return labels


def train():
    with processing_log("MLlib K-Means RFM") as stats:
        frame, reference = profiles(current_facts())
        frame = frame.persist()
        try:
            distinct = frame.select("recency", "frequency", "monetary").distinct().limit(6).count()
            size = frame.count()
            k = min(5, distinct, size - 1)
            if k < 2:
                raise ValueError("Au moins trois clients et deux profils RFM distincts sont nécessaires.")
            estimator = Pipeline(stages=[
                VectorAssembler(inputCols=["recency", "frequency", "monetary"], outputCol="rfm"),
                StandardScaler(inputCol="rfm", outputCol="features", withStd=True, withMean=True),
                KMeans(k=k, seed=17, maxIter=35, predictionCol="cluster_id"),
            ])
            model = estimator.fit(frame)
            scored = model.transform(frame).persist()
            try:
                centers = scored.groupBy("cluster_id").agg(*[F.avg(column).alias(column) for column in
                                                              ("recency", "frequency", "monetary")]).collect()
                if len(centers) < 2:
                    raise ValueError("K-Means a produit un seul cluster distinct.")
                labels = describe_clusters(centers)
                score = ClusteringEvaluator(predictionCol="cluster_id").evaluate(scored)
                version = uuid4().hex
                base = directory("models", "segments", version)
                model.write().save((base / "kmeans").as_posix())
                label_map = F.create_map(*[F.lit(x) for key, value in labels.items() for x in (key, value)])
                results = scored.select("customer_id", "recency", "frequency", "monetary", "cluster_id",
                                        label_map[F.col("cluster_id")].alias("segment_name"))
                results.write.parquet((base / "results").as_posix())
                with connect() as db:
                    db.many("INSERT INTO customer_segments VALUES (?,?,?,?,?,?,?,?,?)", (
                        (uuid4().hex, row.customer_id, row.recency, row.frequency, row.monetary, row.cluster_id,
                         row.segment_name, now(), version) for row in results.toLocalIterator()))
                    db.set_meta("segments_version", version)
                    db.set_meta("segments_silhouette", score)
                stats.update(records=size, k=k, silhouette=score, reference=reference, version=version)
            finally:
                scored.unpersist()
        finally:
            frame.unpersist()
    return stats
