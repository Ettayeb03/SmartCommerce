from threading import RLock
from uuid import uuid4

from pyspark.sql import functions as F

from config.database import connect, processing_log
from config.settings import directory
from config.spark_config import spark_session
from services.data_service import export_snapshot

SCHEMA = """item_id STRING, order_id STRING, customer_id STRING, order_date TIMESTAMP,
status STRING, country STRING, source STRING, product_id STRING, product_name STRING,
category_id STRING, category STRING, quantity INT, unit_price DECIMAL(16,4), subtotal DECIMAL(24,4)"""
PUBLISH_LOCK = RLock()


def publish():
    from pipelines.spark_sql import sales_tables
    with PUBLISH_LOCK, connect() as db:
        revision = db.meta("revision")
        if db.meta("published_revision") == revision:
            return revision
    with PUBLISH_LOCK, processing_log("Publication Silver et Gold") as stats:
        with connect() as db:
            if db.meta("published_revision") == db.meta("revision"):
                return db.meta("revision")
        revision, snapshot = export_snapshot()
        generation = revision + "-" + uuid4().hex[:8]
        silver = directory("silver") / generation
        gold = directory("gold") / generation
        spark = spark_session()
        try:
            facts = spark.read.schema(SCHEMA).option("header", True).option("multiLine", True).csv(snapshot.as_posix())
            facts.withColumn("year", F.year("order_date")).withColumn("month", F.month("order_date")) \
                .write.partitionBy("year", "month").parquet(silver.as_posix())
            # On an empty dataset partitioned Parquet has no data files.
            if not any(silver.rglob("*.parquet")):
                facts.withColumn("year", F.year("order_date")).withColumn("month", F.month("order_date")) \
                    .write.mode("overwrite").parquet(silver.as_posix())
            facts = spark.read.parquet(silver.as_posix()).persist()
            try:
                stats["records"] = facts.count()
                for name, frame in sales_tables(facts).items():
                    frame.write.parquet((gold / name).as_posix())
            finally:
                facts.unpersist()
            with connect() as db:
                db.set_meta("published_revision", revision)
                db.set_meta("generation", generation)
        finally:
            snapshot.unlink(missing_ok=True)
    return revision


def current_facts(refresh=True):
    if refresh:
        publish()
    with connect() as db:
        generation = db.meta("generation")
    if not generation:
        raise ValueError("Importez d’abord des transactions.")
    return spark_session().read.parquet((directory("silver") / generation).as_posix())
