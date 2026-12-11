import json
from pathlib import Path
from statistics import median
from threading import Event, Thread
from time import perf_counter
from uuid import uuid4

from pyspark.sql import functions as F

from config.database import processing_log
from config.settings import directory
from config.spark_config import spark_session
from pipelines.preprocessing import parse, project


def measure(name, operation, repeats, process_id):
    trials, peaks = [], []
    for _ in range(repeats):
        stop = Event()
        readings = []

        def sample():
            try:
                import psutil
                java = psutil.Process(process_id)
                while not stop.is_set():
                    processes = [java, *java.children(recursive=True)]
                    readings.append(sum(proc.memory_info().rss for proc in processes if proc.is_running()))
                    stop.wait(.10)
            except (ImportError, OSError, psutil.Error if "psutil" in locals() else OSError):
                pass

        worker = Thread(target=sample, daemon=True)
        worker.start()
        start = perf_counter()
        try:
            value = operation()
        finally:
            elapsed = perf_counter() - start
            stop.set()
            worker.join()
        trials.append(elapsed)
        peaks.append(max(readings, default=0))
    return {"scenario": name, "seconds": [round(s, 4) for s in trials],
            "median": round(median(trials), 4), "result_rows": value,
            "peak_rss_mib": round(max(peaks) / 2**20, 2) if any(peaks) else None}


def benchmark(path, repeats=3):
    if not 1 <= repeats <= 20:
        raise ValueError("Nombre de répétitions entre 1 et 20.")
    spark = spark_session()
    jvm_pid = spark.sparkContext._jvm.java.lang.ProcessHandle.current().pid()
    session = spark.newSession()
    base = directory("gold", "benchmarks", uuid4().hex[:12])
    path = Path(path).resolve().as_posix()
    with processing_log("Benchmark Spark") as log:
        def read_csv():
            return session.read.option("header", True).csv(path)
        parsed = parse(project(read_csv())).where("rejection IS NULL").select("order_id", "quantity", "country")
        typed_path = (base / "typed").as_posix()
        parsed.write.partitionBy("country").parquet(typed_path)
        frame = session.read.parquet(typed_path).cache()
        try:
            count = frame.count()
            if not count:
                raise ValueError("Aucune ligne valide pour le benchmark.")
            country = frame.select("country").distinct().orderBy("country").first()[0]
            df_count = lambda: frame.where(F.col("country") == country).where("quantity>0").count()
            rdd_count = lambda: frame.rdd.filter(lambda row: row.country == country and row.quantity > 0).count()
            csv_count = lambda: parse(project(read_csv())).where("rejection IS NULL AND quantity > 0") \
                .where(F.col("country") == country).count()
            parquet_count = lambda: session.read.parquet(typed_path).where(F.col("country") == country) \
                .where("quantity > 0").count()
            dim = frame.select("country").distinct().withColumn("eligible", F.col("country") == country)
            baseline = frame.join(dim.hint("MERGE"), "country").where("eligible AND quantity>0")
            optimized = (frame.select("country", "quantity").where((F.col("country") == country) & (F.col("quantity") > 0))
                         .join(F.broadcast(dim.where("eligible").select("country")), "country"))
            baseline.explain("formatted")
            optimized.explain("formatted")
            scenarios = [("RDD/cache", rdd_count), ("DataFrame/cache", df_count), ("CSV", csv_count),
                         ("Parquet partitionné", parquet_count), ("Jointure sort-merge", baseline.count),
                         ("Projection, filtre et broadcast", optimized.count)]
            metrics = [measure(name, operation, repeats, jvm_pid) for name, operation in scenarios]
            if len({metric["result_rows"] for metric in metrics}) != 1:
                raise RuntimeError("Les implémentations du benchmark ne donnent pas le même résultat.")
            plans = ("PLAN INITIAL\n" + baseline._jdf.queryExecution().toString() +
                     "\nPLAN OPTIMISÉ\n" + optimized._jdf.queryExecution().toString())
            (base / "plans.txt").write_text(plans, encoding="utf-8")
            pairs = ((0, 1), (2, 3), (4, 5))
            gains = {metrics[new]["scenario"]: round(100 * (metrics[old]["median"] - metrics[new]["median"]) /
                                                       max(.0001, metrics[old]["median"]), 1) for old, new in pairs}
            log.update(records=count, repetitions=repeats, country=country, results=metrics, gains_percent=gains,
                       spark_ui=spark.sparkContext.uiWebUrl, location=str(base))
            (base / "metrics.json").write_text(json.dumps(log, ensure_ascii=False, indent=2), encoding="utf-8")
        finally:
            frame.unpersist()
    return log
