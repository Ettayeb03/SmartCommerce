from pyspark.sql import functions as F


def filtered(facts, start=None, end=None, product=None, category=None, country=None):
    if start:
        facts = facts.where(F.col("order_date") >= F.lit(str(start)))
    if end:
        facts = facts.where(F.col("order_date") < F.date_add(F.lit(str(end)), 1))
    for field, value in {"product_id": product, "category_id": category, "country": country}.items():
        if value:
            facts = facts.where(F.col(field) == F.lit(value))
    return facts


def sales_tables(facts, grain="jour"):
    if grain not in {"jour", "mois", "année"}:
        raise ValueError("Périodicité invalide.")
    period = {"jour": "DAY", "mois": "MONTH", "année": "YEAR"}[grain]
    view = "facts_" + __import__("uuid").uuid4().hex
    facts.createOrReplaceTempView(view)
    query = facts.sparkSession.sql
    line_sales = "status='completed' AND quantity>0"
    revenue = "CASE WHEN status<>'cancelled' THEN subtotal ELSE 0 END"
    order_ct = f"COUNT(DISTINCT CASE WHEN {line_sales} THEN order_id END)"
    common = f"SUM({revenue}) AS chiffre_affaires, {order_ct} AS commandes"
    try:
        return {
            "kpi": query(f"""
                WITH client AS (
                  SELECT customer_id, COUNT(DISTINCT order_id) AS n FROM {view}
                  WHERE customer_id IS NOT NULL AND {line_sales} GROUP BY customer_id
                ), k AS (
                  SELECT COALESCE(SUM({revenue}),0) AS chiffre_affaires,
                  {order_ct} AS commandes, COUNT(DISTINCT customer_id) AS clients,
                  COALESCE(SUM(CASE WHEN {line_sales} THEN quantity ELSE 0 END),0) AS quantites,
                  COUNT(DISTINCT CASE WHEN status='returned' OR (status<>'cancelled' AND quantity<0) THEN order_id END) AS retours,
                  COUNT(DISTINCT CASE WHEN status='cancelled' THEN order_id END) AS annulations,
                  COUNT(DISTINCT order_id) AS total FROM {view}
                )
                SELECT chiffre_affaires, commandes, clients, quantites,
                       COALESCE(try_divide(chiffre_affaires,commandes),0) AS panier_moyen,
                       (SELECT COUNT(*) FROM client) AS clients_actifs,
                       (SELECT COUNT(*) FROM client WHERE n>=2) AS clients_recurrents,
                       COALESCE(try_divide(retours,total),0) AS taux_retour,
                       COALESCE(try_divide(annulations,total),0) AS taux_annulation FROM k
            """),
            "series": query(f"""
                WITH agg AS (
                  SELECT CAST(date_trunc('{period}',order_date) AS DATE) AS periode,
                         {common}, SUM(CASE WHEN quantity<0 AND status<>'cancelled' THEN -quantity ELSE 0 END) AS retours
                  FROM {view} GROUP BY 1
                )
                SELECT *, LAG(chiffre_affaires) OVER (ORDER BY periode) AS ca_precedent FROM agg ORDER BY periode
            """),
            "products": query(f"""
                WITH dim AS (SELECT product_id, MAX(product_name) AS product_name FROM {view} GROUP BY product_id),
                agg AS (SELECT product_id, {common} FROM {view} GROUP BY product_id)
                SELECT a.*, d.product_name, DENSE_RANK() OVER (ORDER BY chiffre_affaires DESC) AS rang
                FROM agg a JOIN dim d ON a.product_id=d.product_id ORDER BY rang, product_id
            """),
            "categories": query(f"SELECT category_id, category, {common} FROM {view} GROUP BY 1,2 ORDER BY 3 DESC"),
            "countries": query(f"SELECT country, {common} FROM {view} GROUP BY country ORDER BY 2 DESC"),
            "seasonality": query(f"SELECT month(order_date) AS mois, {common} FROM {view} GROUP BY 1 ORDER BY 1"),
        }
    finally:
        facts.sparkSession.catalog.dropTempView(view)
