from collections import Counter
from datetime import datetime
from decimal import Decimal, InvalidOperation


def normalize_row(row):
    record = {key: (str(value).strip() if value is not None else "") for key, value in row.asDict().items()}
    issues = []
    if not record["order_id"] or not record["product_id"]:
        issues.append("identifiant absent")
    try:
        date = record["order_date"]
        try:
            record["order_date"] = datetime.fromisoformat(date).isoformat(sep=" ")
        except ValueError:
            for fmt in ("%m/%d/%Y %H:%M", "%m/%d/%Y %H:%M:%S", "%d/%m/%Y %H:%M"):
                try:
                    record["order_date"] = datetime.strptime(date, fmt).isoformat(sep=" ")
                    break
                except ValueError:
                    pass
            else:
                raise
    except ValueError:
        issues.append("date invalide")
    try:
        quantity = Decimal(record["quantity"])
        if not quantity.is_finite() or not quantity or abs(quantity) > 1000000 or quantity != int(quantity):
            raise ValueError
        record["quantity"] = int(quantity)
    except (InvalidOperation, ValueError):
        issues.append("quantité invalide")
    try:
        price = Decimal(record["unit_price"].replace(",", "."))
        if not price.is_finite() or price < 0:
            raise ValueError
        record["unit_price"] = price
    except (InvalidOperation, ValueError):
        issues.append("prix invalide")
    record["product_name"] = record["product_name"] or record["product_id"]
    record["country"] = record["country"] or "Inconnu"
    record["category"] = record["category"] or "Non classé"
    record["status"] = record["status"].lower()
    cancelled = record["order_id"].upper().startswith("C") and not record["order_id"].upper().startswith("CLI-")
    if cancelled or record["status"] == "cancelled":
        record["status"] = "cancelled"
    elif isinstance(record["quantity"], int) and record["quantity"] < 0:
        record["status"] = "returned"
    else:
        record["status"] = record["status"] or "completed"
    if record["status"] not in ("completed", "returned", "cancelled"):
        issues.append("statut invalide")
    if not issues:
        if record["status"] == "returned":
            record["quantity"] = -abs(record["quantity"])
        record["subtotal"] = 0 if record["status"] == "cancelled" else record["quantity"] * record["unit_price"]
    return record, issues


def rdd_prepare(frame):
    def key(record):
        return tuple(record[column] for column in ("order_id", "product_id", "order_date", "quantity", "unit_price"))

    return (frame.rdd.map(normalize_row).filter(lambda pair: not pair[1]).map(lambda pair: pair[0])
            .map(lambda record: (key(record), record))
            .reduceByKey(lambda left, right: min(left, right, key=lambda row: (row["country"], row["customer_id"],
                                                                              row["product_name"], row["category"])))
            .values())


def rdd_audit(frame):
    return dict(frame.rdd.map(normalize_row)
                .map(lambda pair: Counter(pair[1] or ["valide"]))
                .fold(Counter(), lambda left, right: left + right))
