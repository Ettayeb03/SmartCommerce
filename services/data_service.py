import csv
import hashlib
from pathlib import Path
from uuid import uuid4

from config.database import connect
from config.settings import directory

ENTITIES = {
    "customers": ("customer_id", "country", "registration_date"),
    "categories": ("category_id", "category_name", "description"),
    "products": ("product_id", "product_name", "category_id", "current_price", "stock_quantity",
                 "minimum_stock", "purchase_cost", "is_simulated"),
    "orders": ("order_id", "customer_id", "order_date", "status", "country", "total_amount", "source"),
    "order_items": ("item_id", "order_id", "product_id", "quantity", "unit_price", "subtotal"),
}
SNAPSHOT_QUERY = """
SELECT i.item_id,o.order_id,o.customer_id,o.order_date,o.status,o.country,o.source,
       p.product_id,p.product_name,c.category_id,c.category_name AS category,
       i.quantity,i.unit_price,i.subtotal
FROM order_items i JOIN orders o ON o.order_id=i.order_id
JOIN products p ON p.product_id=i.product_id JOIN categories c ON c.category_id=p.category_id
"""


def list_rows(table, search="", page=0, size=50, filter_column=None, filter_value=None):
    columns = ENTITIES[table]
    size = min(500, max(1, int(size)))
    exact = filter_column in columns and filter_value not in (None, "")
    terms = [f"LOWER(COALESCE(CAST({column} AS TEXT),'')) LIKE ?" for column in columns]
    where = "(" + " OR ".join(terms) + ")"
    args = ["%" + search.lower() + "%"] * len(columns)
    if exact:
        where += f" AND CAST({filter_column} AS TEXT)=?"
        args.append(str(filter_value))
    with connect() as db:
        total = db.value(f"SELECT COUNT(*) FROM {table} WHERE {where}", args)
        frame = db.frame(f"SELECT * FROM {table} WHERE {where} ORDER BY {columns[0]} LIMIT ? OFFSET ?",
                         [*args, size, max(0, page) * size])
    return frame, total


def _refresh_order(db, order_id):
    db.execute("""UPDATE orders SET total_amount=COALESCE((
        SELECT SUM(subtotal) FROM order_items WHERE order_id=?),0) WHERE order_id=?""", (order_id, order_id))


def save_entity(table, values, create=False):
    from datetime import datetime
    columns = ENTITIES[table]
    if any(key not in columns for key in values) or not values.get(columns[0]):
        raise ValueError("Colonnes ou identifiant invalides.")
    values = dict(values)
    with connect() as db:
        old_order = None
        if table == "orders":
            values["order_date"] = datetime.fromisoformat(str(values["order_date"])).strftime("%Y-%m-%d %H:%M:%S")
            values["total_amount"] = 0
        if table == "order_items":
            old_order = db.value("SELECT order_id FROM order_items WHERE item_id=?", (values["item_id"],))
            order_status = db.value("SELECT status FROM orders WHERE order_id=?", (values["order_id"],))
            if order_status == "returned":
                values["quantity"] = -abs(values["quantity"])
            values["subtotal"] = 0 if order_status == "cancelled" else values["unit_price"] * values["quantity"]
        if create:
            db.execute(f"INSERT INTO {table} ({','.join(values)}) VALUES ({','.join('?' for _ in values)})",
                       tuple(values.values()))
        else:
            columns_to_update = [column for column in values if column != columns[0]]
            assignments = ",".join(f"{column}=?" for column in columns_to_update)
            if not db.execute(f"UPDATE {table} SET {assignments} WHERE {columns[0]}=?",
                              [*(values[column] for column in columns_to_update), values[columns[0]]]).rowcount:
                raise ValueError("Enregistrement introuvable.")
        if table == "order_items":
            for order in {old_order, values["order_id"]} - {None}:
                _refresh_order(db, order)
        if table == "orders":
            if values["status"] == "returned":
                db.execute("UPDATE order_items SET quantity=-ABS(quantity) WHERE order_id=?", (values["order_id"],))
            db.execute("UPDATE order_items SET subtotal=quantity*unit_price*? WHERE order_id=?",
                       (int(values["status"] != "cancelled"), values["order_id"]))
            _refresh_order(db, values["order_id"])
        db.touch()


def delete_entity(table, key):
    primary = ENTITIES[table][0]
    with connect() as db:
        order = db.value("SELECT order_id FROM order_items WHERE item_id=?", (key,)) if table == "order_items" else None
        db.execute(f"DELETE FROM {table} WHERE {primary}=?", (key,))
        if order:
            _refresh_order(db, order)
        db.touch()


def category_id(category):
    return ("UNCLASSIFIED" if category == "Non classé" else
            "CAT-" + hashlib.sha256(category.encode()).hexdigest()[:18])


def save_batch(rows, source):
    """Replay-safe ingest. One transaction covers dimensions, facts and order totals."""
    inserted = 0
    with connect() as db:
        # Serialize data imports with other ingestion transactions on PostgreSQL.
        if db.postgres:
            db.execute("SELECT pg_advisory_xact_lock(412128)")
        seen = set()
        batch = []

        def flush(chunk):
            nonlocal inserted
            dimensions, customers, orders, items, categories = {}, {}, {}, [], {}
            for row in chunk:
                cat = category_id(row.category)
                categories[cat] = (cat, row.category, None)
                price = float(row.unit_price)
                dimensions[row.product_id] = (row.product_id, row.product_name, cat, price, 45, 10, round(price * .55, 4), 1)
                ts = row.order_date.strftime("%Y-%m-%d %H:%M:%S")
                if row.customer_id:
                    customers[row.customer_id] = (row.customer_id, row.country, ts[:10])
                orders[row.order_id] = (row.order_id, row.customer_id, ts, row.status, row.country, 0, source)
                items.append((row.item_id, row.order_id, row.product_id, row.quantity, price, float(row.subtotal)))
            db.many("INSERT INTO categories VALUES (?,?,?) ON CONFLICT DO NOTHING", categories.values())
            db.many("INSERT INTO customers VALUES (?,?,?) ON CONFLICT DO NOTHING", customers.values())
            db.many("INSERT INTO products VALUES (?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING", dimensions.values())
            db.many("INSERT INTO orders VALUES (?,?,?,?,?,?,?) ON CONFLICT DO NOTHING", orders.values())
            # Multi-value inserts are bounded for SQLite and PostgreSQL.
            marks = ",".join(["(?,?,?,?,?,?)"] * len(items))
            cursor = db.execute("INSERT INTO order_items VALUES " + marks + " ON CONFLICT DO NOTHING",
                                [value for item in items for value in item])
            inserted += cursor.rowcount
            seen.update(orders)

        for row in rows:
            batch.append(row)
            if len(batch) == 120:
                flush(batch)
                batch.clear()
        if batch:
            flush(batch)
        changed = sorted(seen)
        for start in range(0, len(changed), 500):
            ids = changed[start:start + 500]
            placeholders = ','.join('?' for _ in ids)
            db.execute(f'UPDATE orders SET total_amount=COALESCE((SELECT SUM(subtotal) FROM order_items '
                       f'WHERE order_items.order_id=orders.order_id),0) WHERE order_id IN ({placeholders})', ids)
        if inserted:
            db.touch()
    return inserted


def export_snapshot():
    """Stream relational facts to the Spark ingestion boundary without collecting the result."""
    target = directory("tmp") / f"snapshot-{uuid4().hex}.csv"
    with connect() as db, target.open("w", encoding="utf-8", newline="") as file:
        if db.postgres:
            db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        revision = db.meta("revision")
        cursor = db.connection.cursor(name="snapshot") if db.postgres else db.connection.cursor()
        try:
            cursor.execute(SNAPSHOT_QUERY)
            sample = cursor.fetchmany(1000)
            columns = [column[0] for column in cursor.description]
            writer = csv.writer(file)
            writer.writerow(columns)
            while sample:
                writer.writerows(tuple(dict(row).values()) for row in sample)
                sample = cursor.fetchmany(1000)
        finally:
            cursor.close()
    return revision, target
