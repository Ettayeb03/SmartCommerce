from datetime import datetime
from hashlib import sha256

from pyspark.sql import functions as F

from config.database import connect, now, processing_log
from config.settings import directory
from config.spark_config import spark_session
from services.alert_service import evaluate

SCHEMA = """event_id STRING, customer_id STRING, product_id STRING, quantity STRING, unit_price STRING,
event_time STRING, country STRING, status STRING, _corrupt_record STRING"""


def validate(frame):
    parsed = (frame.withColumn("stamp", F.try_to_timestamp("event_time"))
              .withColumn("qty", F.when(F.col("quantity").rlike(r"^\d+$"), F.col("quantity").try_cast("int")))
              .withColumn("price", F.col("unit_price").try_cast("decimal(16,4)")))
    parsed = parsed.withColumn("rejection",
        F.when(F.col("_corrupt_record").isNotNull(), "JSON illisible")
        .when(F.col("event_id").isNull() | ~F.col("event_id").rlike("^[a-zA-Z0-9_-]{1,80}$"), "identifiant invalide")
        .when(F.col("stamp").isNull(), "date invalide")
        .when(F.col("qty").isNull() | ~F.col("qty").between(1, 1000000), "quantité invalide")
        .when(F.col("price").isNull() | (F.col("price") < 0), "prix invalide")
        .when(F.col("status").isNull() | ~F.col("status").isin("completed", "returned", "cancelled"), "statut invalide")
        .when(F.col("customer_id").isNull() | F.col("product_id").isNull() |
              F.col("country").isNull() | (F.length(F.trim("country")) == 0), "dimension manquante"))
    good = parsed.where("rejection IS NULL").withColumn("bucket", F.window("stamp", "1 minute"))
    bad = parsed.where("rejection IS NOT NULL").withColumn("bucket", F.lit(None).cast("struct<start:timestamp,end:timestamp>"))
    return good.unionByName(bad)


def persist_batch(frame, batch_id):
    stats = {"batch_id": batch_id, "records": 0, "rejected": 0, "replayed": 0}
    with processing_log("Structured Streaming") as log:
        with connect() as db:
            if db.postgres:
                db.execute("SELECT pg_advisory_xact_lock(412128)")
            for row in frame.toLocalIterator():
                received = now()
                rejection = row.rejection
                if not rejection:
                    customer_ok = db.value("SELECT 1 FROM customers WHERE customer_id=?", (row.customer_id,))
                    product_ok = db.value("SELECT 1 FROM products WHERE product_id=?", (row.product_id,))
                    if not (customer_ok and product_ok):
                        rejection = "client ou produit inconnu"
                identity = row.event_id if row.event_id and not row.rejection else (
                    "bad-" + sha256(repr(row.asDict()).encode()).hexdigest())
                stamp = row.stamp.strftime("%Y-%m-%d %H:%M:%S") if row.stamp else received
                qty = row.qty if not rejection and row.status == "completed" else 0
                if not rejection and row.status == "returned":
                    qty = -row.qty
                amount = float(qty * row.price) if not rejection else 0
                inserted = db.execute("""INSERT INTO stream_events VALUES (?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(event_id) DO NOTHING""",
                    (identity, stamp, received, int(not rejection), row.product_id, row.status, qty, amount, rejection))
                if not inserted.rowcount:
                    stats["replayed"] += 1
                    continue
                if rejection:
                    stats["rejected"] += 1
                    continue
                stats["records"] += 1
                order = "STREAM-" + identity
                db.execute("INSERT INTO orders VALUES (?,?,?,?,?,?,?)",
                           (order, row.customer_id, stamp, row.status, row.country, amount, "stream-simulé"))
                db.execute("INSERT INTO order_items VALUES (?,?,?,?,?,?)",
                           (order, order, row.product_id, qty or row.qty, float(row.price), amount))
                db.execute("""UPDATE products SET stock_quantity=CASE WHEN stock_quantity-? < 0
                    THEN 0 ELSE stock_quantity-? END WHERE product_id=?""", (qty, qty, row.product_id))
                start, end = (value.strftime("%Y-%m-%d %H:%M:%S") for value in row.bucket)
                db.execute("""INSERT INTO stream_windows VALUES (?,?,1,?,?,?,?)
                    ON CONFLICT(window_start) DO UPDATE SET
                    transactions=stream_windows.transactions+1,
                    quantity=stream_windows.quantity+excluded.quantity, revenue=stream_windows.revenue+excluded.revenue,
                    returns=stream_windows.returns+excluded.returns, cancellations=stream_windows.cancellations+excluded.cancellations""",
                    (start, end, qty, amount, int(row.status == "returned"), int(row.status == "cancelled")))
            if stats["records"]:
                db.touch()
        # If alert evaluation fails, replay retains the facts and retries alert evaluation.
        stats["alerts"] = evaluate()
        log.update(stats)


def start(available=False):
    spark = spark_session()
    if any(query.name == "smartcommerce_stream" for query in spark.streams.active):
        raise ValueError("Le flux est déjà actif dans ce processus.")
    input_path = directory("bronze", "stream")
    checkpoint = directory("checkpoints", "transactions")
    incoming = (spark.readStream.schema(SCHEMA).option("columnNameOfCorruptRecord", "_corrupt_record")
                .option("maxFilesPerTrigger", 30).json(input_path.as_posix()))
    writer = (validate(incoming).writeStream.queryName("smartcommerce_stream").outputMode("append")
              .option("checkpointLocation", checkpoint.as_posix()).foreachBatch(persist_batch))
    return writer.trigger(availableNow=True).start() if available else writer.trigger(processingTime="5 seconds").start()
