"""Run with SC_FULL_TEST=1 and a disposable PostgreSQL or SQLite database."""
from datetime import datetime, timezone
import json
import os
from uuid import uuid4

import pytest

from config.database import connect, create_schema
from config.settings import directory
from pipelines.dataframe_processing import current_facts
from pipelines.ingestion import ingest
from pipelines.spark_sql import filtered, sales_tables
from scripts.demo_data import demo_csv

pytestmark = pytest.mark.skipif(os.getenv("SC_FULL_TEST") != "1", reason="Environnement Spark de recette requis.")


def test_end_to_end():
    from machine_learning.demand_forecasting import train as forecast
    from machine_learning.recommendation import for_customer, train as als
    from machine_learning.segmentation import train as rfm
    from services.graph_service import graph_frame, run_graph
    from streaming.simulator import simulate
    from streaming.stream_processor import start

    create_schema()
    demo = demo_csv(days=90)
    stats = ingest(demo, "simulation")
    assert stats["records"] > 800 and stats["rejected"] == 0
    replay = ingest(demo, "simulation")
    assert replay["records"] == 0 and replay["already_present"] == stats["records"]
    facts = current_facts()
    kpi = sales_tables(facts)["kpi"].first()
    with connect() as db:
        expected = db.rows("""SELECT SUM(i.subtotal) AS net,
             COUNT(DISTINCT CASE WHEN o.status='completed' AND i.quantity>0 THEN o.order_id END) AS orders
             FROM orders o JOIN order_items i ON o.order_id=i.order_id""")[0]
    assert float(kpi.chiffre_affaires) == pytest.approx(float(expected["net"]), abs=.01)
    assert kpi.commandes == expected["orders"]
    cut = sales_tables(filtered(facts, country="Maroc"))["kpi"].first()
    assert 0 < cut.commandes < kpi.commandes
    assert 0 < rfm()["k"] <= 5
    assert als(5)["k"] == 5
    popular, method = for_customer(None, 5)
    assert len(popular) == 5 and "Popularité" in method
    assert forecast("product_id", "P01", 7)["records"] == 7
    with connect() as db:
        category = db.value("SELECT category_id FROM products WHERE product_id='P01'")
    assert forecast("category_id", category, 30)["records"] == 30
    assert run_graph()["records"] > 10
    assert not graph_frame("co_purchase").empty

    assert simulate(8, 0, seed=17) == 8
    inbox = directory("bronze", "stream")
    duplicate = sorted(inbox.glob("*.json"))[0].read_text(encoding="utf-8")
    (inbox / "dedup.json").write_text(duplicate, encoding="utf-8")
    (inbox / "invalid.json").write_text('{"quantity":0}', encoding="utf-8")
    first_query = start(available=True)
    first_query.awaitTermination(120)
    assert not first_query.isActive
    assert simulate(3, 0, seed=18) == 3
    second_query = start(available=True)
    second_query.awaitTermination(120)
    assert not second_query.isActive
    with connect() as db:
        assert db.value("SELECT COUNT(*) FROM stream_events WHERE is_valid=1") == 11
        assert db.value("SELECT COUNT(*) FROM stream_events WHERE is_valid=0") == 1
        assert db.value("SELECT SUM(transactions) FROM stream_windows") == 11
