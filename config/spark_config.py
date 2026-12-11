import atexit
import os
import shutil
import subprocess
import sys
import tempfile
import time
from functools import lru_cache
from pathlib import Path

import pyspark
from pyspark.serializers import UTF8Deserializer, read_int
from pyspark.sql import SparkSession

from config.settings import MASTER, SHUFFLE_PARTITIONS, directory


def windows_gateway():
    """Launch the packaged Spark JVM directly, including when the path contains spaces."""
    if "PYSPARK_GATEWAY_PORT" in os.environ:
        return
    jars = Path(pyspark.__file__).parent / "jars"
    java = Path(os.environ["JAVA_HOME"]) / "bin" / "java.exe" if "JAVA_HOME" in os.environ else shutil.which("java")
    if not java:
        raise RuntimeError("Installez Java 21 et configurez JAVA_HOME.")
    options = ["-XX:+IgnoreUnrecognizedVMOptions"]
    for module in ("java.lang", "java.lang.invoke", "java.lang.reflect", "java.io", "java.net",
                   "java.nio", "java.util", "java.util.concurrent", "java.util.concurrent.atomic",
                   "jdk.internal.ref", "sun.nio.ch", "sun.nio.cs", "sun.security.action", "sun.util.calendar"):
        options += [f"--add-opens=java.base/{module}=ALL-UNNAMED"]
    with tempfile.TemporaryDirectory(dir=directory("tmp")) as tmp:
        connection_file = Path(tmp) / "gateway"
        env = dict(os.environ, _PYSPARK_DRIVER_CONN_INFO_PATH=str(connection_file))
        proc = subprocess.Popen(
            [str(java), *options, "-Xmx" + os.getenv("SPARK_DRIVER_MEMORY", "4g"),
             "-cp", str(jars / "*"), "org.apache.spark.deploy.SparkSubmit", "pyspark-shell"],
            env=env, stdin=subprocess.PIPE,
        )
        try:
            for _ in range(400):
                if connection_file.exists():
                    with connection_file.open("rb") as file:
                        port, secret = str(read_int(file)), UTF8Deserializer().loads(file)
                    os.environ.update(PYSPARK_GATEWAY_PORT=port, PYSPARK_GATEWAY_SECRET=secret)
                    atexit.register(proc.terminate)
                    return
                if proc.poll() is not None:
                    break
                time.sleep(0.1)
            raise RuntimeError("La passerelle Spark n'a pas démarré. Vérifiez le journal Java.")
        except BaseException:
            proc.terminate()
            raise


@lru_cache(maxsize=1)
def spark_session():
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["SPARK_HOME"] = str(Path(pyspark.__file__).resolve().parent)
    if os.name == "nt":
        windows_gateway()
    session = (
        SparkSession.builder.appName("SmartCommerce").master(MASTER)
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.ui.enabled", os.getenv("SPARK_UI", "true"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", SHUFFLE_PARTITIONS)
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.python.worker.faulthandler.enabled", "true")
        .config("spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version", "2")
        .config("spark.sql.warehouse.dir", directory("warehouse").as_posix())
        .config("spark.local.dir", str(directory("spark-tmp")))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("WARN")
    return session
