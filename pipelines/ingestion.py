from pathlib import Path
from hashlib import sha256
import csv
import shutil
from uuid import uuid4

from config.database import processing_log
from config.settings import directory
from config.spark_config import spark_session
from pipelines.preprocessing import clean, parse, project
from pipelines.dataframe_processing import publish
from services.data_service import save_batch


def xlsx_to_csv(source, target):
    from openpyxl import load_workbook
    book = load_workbook(source, read_only=True, data_only=True)
    header = None
    try:
        with target.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            for sheet in book.worksheets:
                rows = sheet.values
                columns = next(rows, None)
                if columns is None:
                    continue
                if header is None:
                    header = columns
                    writer.writerow(header)
                if columns != header:
                    raise ValueError(f"Colonnes différentes dans la feuille {sheet.title}.")
                writer.writerows(rows)
    finally:
        book.close()


def ingest(source, origin="import"):
    path = Path(source)
    suffix = path.suffix.lower()
    if suffix not in (".csv", ".json", ".parquet", ".xlsx") or not path.is_file():
        raise ValueError("Fournissez un fichier CSV, JSON, Parquet ou XLSX.")
    digest = sha256()
    with path.open("rb") as file:
        for block in iter(lambda: file.read(1 << 20), b""):
            digest.update(block)
    bronze = directory("bronze") / (digest.hexdigest() + suffix)
    temp = bronze.with_name(bronze.name + "." + uuid4().hex + ".tmp")
    if not bronze.exists():
        shutil.copyfile(path, temp)
        temp.replace(bronze)
    reader = spark_session().read
    target = None
    with processing_log("Import historique") as stats:
        try:
            if suffix == ".xlsx":
                target = directory("tmp") / f"{uuid4().hex}.csv"
                xlsx_to_csv(bronze, target)
            if suffix in (".csv", ".xlsx"):
                raw = reader.option("header", True).option("multiLine", True).csv((target or bronze).as_posix())
            elif suffix == ".json":
                raw = reader.json(bronze.as_posix())
                if len(raw.columns) <= 1 and "_corrupt_record" in raw.columns:
                    raw = reader.option("multiLine", True).json(bronze.as_posix())
            else:
                raw = reader.parquet(bronze.as_posix())
            parsed = parse(project(raw)).persist()
            try:
                counts = {row.rejection or "valide": row["count"]
                          for row in parsed.groupBy("rejection").count().collect()}
                accepted = clean(parsed).drop("year", "month").persist()
                try:
                    clean_count = accepted.count()
                    if not clean_count:
                        raise ValueError(f"Aucune ligne valide : {counts}")
                    inserted = save_batch(accepted.toLocalIterator(), origin)
                finally:
                    accepted.unpersist()
            finally:
                parsed.unpersist()
            stats.update(records=inserted, raw=sum(counts.values()), rejected=sum(counts.values()) - counts.get("valide", 0),
                         duplicates=counts.get("valide", 0) - clean_count, already_present=clean_count - inserted,
                         accepted=clean_count, reasons=counts, bronze=bronze.name)
            stats["revision"] = publish()
        finally:
            if target:
                target.unlink(missing_ok=True)
    return stats
