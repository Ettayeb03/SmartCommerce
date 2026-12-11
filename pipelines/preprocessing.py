from pyspark.sql import functions as F, Window

FIELDS = ("order_id", "product_id", "product_name", "quantity", "order_date", "unit_price",
          "customer_id", "country", "status", "category")
ALIASES = {
    "order_id": ("orderid", "invoice", "invoiceno"),
    "product_id": ("productid", "stockcode"),
    "product_name": ("productname", "description"),
    "quantity": ("quantity",),
    "order_date": ("orderdate", "invoicedate", "eventtime", "date"),
    "unit_price": ("unitprice", "price"),
    "customer_id": ("customerid", "clientid"),
    "country": ("country", "pays"),
    "status": ("status", "statut"),
    "category": ("category", "categorie"),
}
REQUIRED = {"order_id", "product_id", "quantity", "order_date", "unit_price"}


def normalize_header(name):
    return "".join(char for char in name.lower() if char.isalnum())


def project(frame):
    columns = {normalize_header(column): column for column in frame.columns}
    expressions, missing = [], []
    for key, aliases in ALIASES.items():
        name = next((columns[alias] for alias in aliases if alias in columns), None)
        if name is None and key in REQUIRED:
            missing.append(key)
        value = F.col("`" + name.replace("`", "``") + "`").cast("string") if name else F.lit(None).cast("string")
        expressions.append(value.alias(key))
    if missing:
        raise ValueError("Colonnes requises absentes : " + ", ".join(sorted(missing)))
    return frame.select(*expressions)


def _text(name):
    value = F.trim(F.col(name))
    return F.when(F.length(value) > 0, value)


def parse(raw):
    fields = raw.select(*[_text(name).alias(name) for name in FIELDS])
    dates = [F.try_to_timestamp("order_date")]
    for pattern in ("M/d/yyyy H:mm", "M/d/yyyy H:mm:ss", "d/M/yyyy H:mm", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"):
        dates.append(F.try_to_timestamp("order_date", F.lit(pattern)))
    status = F.lower(F.col("status"))
    fields = (
        fields.withColumn("order_date", F.coalesce(*dates))
        .withColumn("quantity", F.when(F.col("quantity").rlike(r"^[+-]?\d+(\.0+)?$"),
                                      F.col("quantity").try_cast("decimal(20,2)").try_cast("int")))
        .withColumn("unit_price", F.regexp_replace("unit_price", ",", ".").try_cast("decimal(16,4)"))
        .withColumn("customer_id", F.regexp_replace("customer_id", r"^(\d+)\.0+$", "$1"))
        .withColumn("country", F.coalesce("country", F.lit("Inconnu")))
        .withColumn("product_name", F.coalesce("product_name", "product_id"))
        .withColumn("category", F.coalesce("category", F.lit("Non classé")))
        .withColumn("status", F.when(F.upper("order_id").startswith("C") & ~F.upper("order_id").startswith("CLI-"),
                                    "cancelled")
                    .when(status == "cancelled", "cancelled")
                    .when(F.col("quantity") < 0, "returned")
                    .otherwise(F.coalesce(status, F.lit("completed"))))
    )
    return fields.withColumn("rejection",
        F.when(F.col("order_id").isNull() | F.col("product_id").isNull(), "identifiant absent")
        .when(F.col("order_date").isNull(), "date invalide")
        .when(F.col("quantity").isNull() | (F.col("quantity") == 0) | (F.abs("quantity") > 1000000), "quantité invalide")
        .when(F.col("unit_price").isNull() | (F.col("unit_price") < 0), "prix invalide")
        .when(~F.col("status").isin("completed", "cancelled", "returned"), "statut invalide"))


def clean(parsed):
    valid = parsed.where("rejection IS NULL").drop("rejection")
    order = Window.partitionBy("order_id")
    valid = valid.withColumn("status",
        F.when(F.max(F.when(F.col("status") == "cancelled", 1).otherwise(0)).over(order) == 1, "cancelled")
        .when(F.max(F.when(F.col("status") == "completed", 1).otherwise(0)).over(order) == 0, "returned")
        .otherwise("completed"))
    asset = F.when(F.col("status") == "cancelled", 0).otherwise(F.col("quantity"))
    valid = valid.withColumn("quantity", F.when(F.col("status") == "returned", -F.abs("quantity"))
                             .otherwise(F.col("quantity")))
    # Stable identity across files and retries. Null values are encoded explicitly.
    identity = F.to_json(F.struct("order_id", "product_id", "quantity", "order_date", "unit_price"),
                         {"ignoreNullFields": "false"})
    valid = valid.withColumn("item_id", F.sha2(identity, 256))
    stable = Window.partitionBy("item_id").orderBy("country", "customer_id", "product_name", "category")
    return (valid.withColumn("_line", F.row_number().over(stable)).where("_line = 1").drop("_line")
            .withColumn("subtotal", (asset * F.col("unit_price")).cast("decimal(24,4)"))
            .withColumn("year", F.year("order_date")).withColumn("month", F.month("order_date")))
