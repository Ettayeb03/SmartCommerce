import csv
from io import BytesIO
import json
import sqlite3

import openpyxl
import pandas as pd
import pytest

from config import database
from pipelines.rdd_processing import normalize_row
from services.alert_service import evaluate, resolve
from services.auth_service import add_user, authenticate, get_user, update_user
from services.data_service import delete_entity, list_rows, save_entity
from services.export_service import export


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(database, "DATABASE_URL", "sqlite:///" + str(tmp_path / "test.db"))
    database.create_schema()
    return database


def test_security_roles_and_session(db):
    add_user("Admin", "admin@example.test", "Only-for-local-test#", "admin")
    add_user("analyst", "analyst@example.test", "Temporary-password#", "analyst")
    assert authenticate("admin", "incorrect") is None
    admin = authenticate("ADMIN", "Only-for-local-test#")
    analyst = authenticate("analyst", "Temporary-password#")
    assert get_user(admin)["role"] == "admin"
    with db.connect() as sql:
        assert sql.value("SELECT password_hash FROM users WHERE user_id=?", (analyst,)).startswith("$argon2id$")
    with pytest.raises(ValueError):
        update_user(admin, admin, "analyst", False)
    update_user(admin, analyst, "analyst", False)
    assert get_user(analyst) is None
    assert authenticate("analyst", "Temporary-password#") is None


def test_crud_integrity_and_alerts(db):
    save_entity("customers", dict(customer_id="X", country="Maroc", registration_date=None), True)
    save_entity("products", dict(product_id="P", product_name="Lampe", category_id="UNCLASSIFIED",
                                 current_price=10, stock_quantity=1, minimum_stock=4, purchase_cost=4, is_simulated=1), True)
    save_entity("orders", dict(order_id="O", customer_id="X", order_date="2025-01-01", status="completed",
                               country="Maroc", source="test"), True)
    save_entity("order_items", dict(item_id="I", order_id="O", product_id="P", quantity=2, unit_price=10), True)
    with pytest.raises(sqlite3.IntegrityError):
        delete_entity("products", "P")
    frame, count = list_rows("orders", "maroc", filter_column="status", filter_value="completed")
    assert count == 1 and frame.iloc[0].total_amount == 20
    assert evaluate() >= 1
    assert evaluate() == 0
    with db.connect() as sql:
        alert = sql.value("SELECT alert_id FROM alerts LIMIT 1")
    resolve(alert)
    with db.connect() as sql:
        assert sql.value("SELECT status FROM alerts WHERE alert_id=?", (alert,)) == "resolved"
    delete_entity("orders", "O")
    assert list_rows("order_items")[1] == 0


def test_rdd_normalization():
    from pyspark.sql import Row

    row = Row(order_id=" 001 ", product_id="X", order_date="2025-01-01 12:00:00", quantity="-2",
              unit_price="5,99", country="", product_name="", customer_id="", category=None, status="")
    record, issues = normalize_row(row)
    assert not issues and record["status"] == "returned" and str(record["subtotal"]) == "-11.98"
    assert record["country"] == "Inconnu"
    bad = row.asDict() | {"quantity": "1.5", "order_date": "invalid"}
    assert normalize_row(Row(**bad))[1] == ["date invalide", "quantité invalide"]


def test_export_formats():
    frame = pd.DataFrame({"Nom": ["=1+1", "Alerte déjà traitée"], "Unités": [3, 4]})
    csv_bytes, _, _ = export(frame, "CSV", "Test")
    assert list(csv.DictReader(csv_bytes.decode("utf-8-sig").splitlines()))[0]["Nom"] == "'=1+1"
    xlsx, _, _ = export(frame, "Excel", "Test")
    assert openpyxl.load_workbook(BytesIO(xlsx)).active["A2"].data_type == "s"
    pdf, _, _ = export(frame, "PDF", "Test")
    import pymupdf
    with pymupdf.open(stream=pdf) as document:
        assert "Alerte déjà traitée" in document[0].get_text()


def test_streamlit_login_and_role_navigation(db, monkeypatch):
    from streamlit.testing.v1 import AppTest

    add_user("analyst", "analyst@example.test", "Temporary-password#", "analyst")
    app = AppTest.from_file("app.py", default_timeout=15).run()
    assert not app.exception
    app.text_input[0].set_value("analyst")
    app.text_input[1].set_value("Temporary-password#")
    app.button[0].click().run()
    assert not app.exception
    assert app.session_state["role"] == "analyst"
    assert app.title[0].value == "Tableau de bord"
    app.button(key="logout").click().run()
    assert app.title[0].value == "SmartCommerce"
