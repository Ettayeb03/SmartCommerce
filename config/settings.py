import os
from pathlib import Path

from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")
DATA = Path(os.getenv("SC_DATA_DIR", "var"))
if not DATA.is_absolute():
    DATA = ROOT / DATA
DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///")
MASTER = os.getenv("SPARK_MASTER", "local[*]")
SHUFFLE_PARTITIONS = os.getenv("SPARK_SHUFFLE_PARTITIONS", "16")


def directory(*parts):
    path = DATA.joinpath(*parts)
    path.mkdir(parents=True, exist_ok=True)
    return path
