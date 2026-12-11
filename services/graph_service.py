from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from zipfile import ZipFile, ZIP_DEFLATED
import os
import shutil
import subprocess

import pyspark

from config.database import connect, processing_log
from config.settings import ROOT, directory
from pipelines.dataframe_processing import current_facts
from config.spark_config import spark_session


def run_graph(prepare_only=False):
    with processing_log("Scala GraphX") as stats:
        source = current_facts().where("status='completed' AND quantity>0")
        orders = source.select("order_id", "customer_id", "product_id", "quantity")
        if not orders.take(1):
            raise ValueError("Le graphe nécessite au moins un achat finalisé.")
        version = uuid4().hex[:14]
        base = directory("graph", version)
        graph_input = base / "input"
        orders.write.parquet(graph_input.as_posix())
        results = base / "results"
        stats.update(input=str(graph_input), output=str(results), version=version)
        if prepare_only:
            return stats
        spark = spark_session()
        jars = Path(pyspark.__file__).parent / "jars"
        java = Path(os.environ["JAVA_HOME"]) / "bin" / ("java.exe" if os.name == "nt" else "java") \
            if "JAVA_HOME" in os.environ else shutil.which("java")
        if not java:
            raise RuntimeError("Configurez JAVA_HOME.")
        scala_file = ROOT / "graphx" / "src" / "main" / "scala" / "GraphAnalysis.scala"
        with TemporaryDirectory(dir=directory("tmp")) as temp:
            classes = Path(temp) / "classes"
            classes.mkdir()
            subprocess.run([str(java), "-cp", str(jars / "*"), "scala.tools.nsc.Main", "-usejavacp", "-d", str(classes),
                            str(scala_file)], check=True)
            jar = Path(temp) / "smartcommerce-graphx.jar"
            with ZipFile(jar, "w", ZIP_DEFLATED) as archive:
                for file in classes.rglob("*"):
                    if file.is_file():
                        archive.write(file, file.relative_to(classes).as_posix())
            modules = ("java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net", "java.nio",
                       "java.util", "java.util.concurrent", "sun.nio.ch")
            args = [f"--add-opens=java.base/{module}=ALL-UNNAMED" for module in modules]
            subprocess.run([str(java), *args, "-Xmx" + os.getenv("SPARK_DRIVER_MEMORY", "4g"),
                            "-cp", str(jars / "*"), "org.apache.spark.deploy.SparkSubmit",
                            "--class", "smartcommerce.GraphAnalysis", str(jar),
                            graph_input.as_posix(), results.as_posix()], check=True)
        stats["records"] = spark.read.option("header", True).csv((results / "vertices").as_posix()).count()
        publish_graph(version)
    return stats


def publish_graph(version):
    if not version.isalnum():
        raise ValueError("Version de graphe invalide.")
    results = directory("graph") / version / "results"
    for name in ("vertices", "edges", "co_purchase"):
        if not (results / name / "_SUCCESS").is_file():
            raise ValueError(f"Export incomplet pour {name}.")
    with connect() as db:
        db.set_meta("graph_version", version)


def graph_frame(name, limit=250):
    schemas = {
        "vertices": ("degree", "id LONG, label STRING, degree INT, pagerank DOUBLE, component LONG, weighted_degree LONG"),
        "edges": ("weight", "origin STRING, target STRING, weight LONG"),
        "co_purchase": ("baskets", "product_a STRING, product_b STRING, baskets LONG"),
    }
    if name not in schemas:
        raise ValueError("Résultat GraphX inconnu.")
    with connect() as db:
        version = db.meta("graph_version")
    if not version:
        return None
    path = directory("graph") / version / "results" / name
    field, schema = schemas[name]
    return (spark_session().read.option("header", True).schema(schema).csv(path.as_posix())
            .orderBy(field, ascending=False).limit(limit).toPandas())
