from datetime import date, timedelta
from uuid import uuid4

from config.database import connect, now


def evaluate():
    created = 0
    with connect() as db:
        last = db.value("SELECT MAX(order_date) FROM orders")
        if last:
            last = date.fromisoformat(last[:10])
            recent, previous = str(last - timedelta(days=6)), str(last - timedelta(days=13))
        else:
            recent = previous = "9999-12-31"
        rows = db.rows("""
            WITH weeks AS (
                SELECT i.product_id,
                       SUM(CASE WHEN o.order_date>=? THEN i.quantity ELSE 0 END) AS recent,
                       SUM(CASE WHEN o.order_date<? THEN i.quantity ELSE 0 END) AS previous
                FROM order_items i JOIN orders o ON o.order_id=i.order_id
                WHERE o.order_date>=? AND o.status='completed' AND i.quantity>0 GROUP BY i.product_id
            ), forecasts AS (
                SELECT product_id,SUM(predicted_quantity) AS demand FROM sales_predictions
                WHERE product_id IS NOT NULL AND prediction_date>? AND prediction_date<=?
                AND horizon=CASE WHEN EXISTS (
                    SELECT 1 FROM sales_predictions pref
                    WHERE pref.product_id=sales_predictions.product_id AND pref.horizon=7
                    AND pref.prediction_date=sales_predictions.prediction_date
                ) THEN 7 ELSE 30 END GROUP BY product_id
            )
            SELECT p.*, COALESCE(w.recent,0) AS recent, COALESCE(w.previous,0) AS previous,
                   COALESCE(f.demand,0) AS demand
            FROM products p LEFT JOIN weeks w ON w.product_id=p.product_id
            LEFT JOIN forecasts f ON f.product_id=p.product_id
        """, (recent, recent, previous, str(last) if last else recent,
              str(last + timedelta(days=7)) if last else recent))
        for product in rows:
            stock, minimum = product["stock_quantity"], product["minimum_stock"]
            demand = max(float(product["demand"]), float(product["recent"]))
            alerts = []
            if stock <= minimum:
                alerts.append(("stock_bas", f"Stock de {stock} sous le seuil de {minimum} unités.",
                               "high" if not stock else "medium"))
            if demand > stock:
                alerts.append(("rupture", f"Demande sur 7 jours estimée à {demand:.1f} unités pour {stock} en stock.", "high"))
            recent_units, previous_units = product["recent"], product["previous"]
            if previous_units >= 5 and abs(recent_units - previous_units) / previous_units >= .5:
                change = (recent_units - previous_units) / previous_units
                alerts.append(("variation_ventes", f"Variation sur 7 jours de {change:+.0%}.", "low"))
            for kind, message, severity in alerts:
                sku = product["product_id"]
                flag = f"{sku}:{kind}"
                active = db.execute("UPDATE alerts SET message=?,severity=? WHERE open_key=?",
                                    (message,severity,flag))
                if active.rowcount:
                    continue
                last_message = db.value("""SELECT message FROM alerts WHERE product_id=? AND alert_type=?
                    AND status='resolved' ORDER BY resolved_at DESC,alert_id DESC LIMIT 1""", (sku,kind))
                if last_message == message:
                    continue
                result = db.execute("""INSERT INTO alerts VALUES (?,?,?,?,?,?,'open',NULL,?)
                    ON CONFLICT(open_key) DO NOTHING""",
                    (uuid4().hex, sku, kind, message, severity, now(), flag))
                created += result.rowcount
    return created


def resolve(alert_id):
    with connect() as db:
        db.execute("UPDATE alerts SET status='resolved', resolved_at=?, open_key=NULL WHERE alert_id=? AND status='open'",
                   (now(), alert_id))
