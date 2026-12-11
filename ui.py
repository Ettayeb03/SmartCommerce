from datetime import date

import pandas as pd
import streamlit as st

from config.database import connect
from services.export_service import export


def intro(title, description):
    st.title(title)
    st.caption(description)


def export_button(frame, title, key):
    if frame is None or frame.empty:
        return
    from hashlib import sha256
    fingerprint = sha256(pd.util.hash_pandas_object(frame, index=True).values.tobytes() +
                         repr(tuple(frame.columns)).encode()).hexdigest()
    with st.popover("Exporter"):
        format_name = st.selectbox("Format", ("CSV", "Excel", "PDF"), key=key + "-format")
        if st.button("Préparer le fichier", key=key + "-prepare"):
            try:
                st.session_state[key + "-file"] = (*export(frame, format_name, title), format_name, fingerprint)
            except Exception as error:
                st.error(str(error))
        result = st.session_state.get(key + "-file")
        if result and result[3:] == (format_name, fingerprint):
            data, mime, extension, _, _ = result
            st.download_button("Télécharger", data, f"{key}.{extension}", mime=mime, key=key + "-download")


def visible_count(frame):
    st.caption(f"{len(frame):,} ligne(s) affichée(s)".replace(",", " "))


def fmt(value, decimals=0):
    return f"{float(value or 0):,.{decimals}f}".replace(",", " ").replace(".", ",")


def pandas_limited(frame, size=750):
    output = frame.limit(size).toPandas()
    # DecimalType is represented by Python Decimal in pandas.
    for name, dtype in frame.dtypes:
        if dtype.startswith("decimal") and name in output:
            output[name] = pd.to_numeric(output[name])
    return output


def relational(sql, params=()):
    with connect() as db:
        frame = db.frame(sql, params)
    return frame


def filters(prefix):
    with connect() as db:
        limits = db.rows("SELECT MIN(order_date) AS first, MAX(order_date) AS last FROM orders")[0]
        products = db.rows("SELECT product_id,product_name FROM products ORDER BY product_name LIMIT 500")
        categories = db.rows("SELECT category_id, category_name FROM categories ORDER BY category_name")
        countries = db.rows("SELECT DISTINCT country FROM orders ORDER BY country")
    if not limits["first"]:
        st.info("Importez un historique depuis la gestion des données pour afficher les analyses.")
        st.stop()
    first, last = [date.fromisoformat(limits[column][:10]) for column in ("first", "last")]
    with st.expander("Filtres", expanded=True):
        a, b, c, d = st.columns([2, 2, 2, 1.5])
        dates = a.date_input("Période", (first, last), min_value=first, max_value=last, key=prefix + "-dates")
        names = {item["product_id"]: item["product_name"] for item in products}
        sku = b.text_input("Code produit exact", key=prefix + "-sku").strip()
        product = b.selectbox("Produit", ("", *names), format_func=lambda x: names.get(x, "Tous"),
                              key=prefix + "-product")
        group = {item["category_id"]: item["category_name"] for item in categories}
        category = c.selectbox("Catégorie", ("", *group), format_func=lambda x: group.get(x, "Toutes"),
                               key=prefix + "-cat")
        country = d.selectbox("Pays", ("", *[x["country"] for x in countries]), format_func=lambda x: x or "Tous",
                              key=prefix + "-country")
    if len(dates) != 2:
        st.info("Sélectionnez les deux dates de la période.")
        st.stop()
    return dates[0], dates[1], sku or product, category, country


def model_status(process_name):
    return relational("""SELECT end_time,status,details,error_message FROM processing_logs
        WHERE process_name=? ORDER BY start_time DESC, log_id DESC LIMIT 12""", (process_name,))


def run_action(label, function, key):
    if st.button(label, type="primary", key=key):
        with st.spinner("Traitement Spark en cours…"):
            try:
                result = function()
            except Exception as error:
                st.error(str(error))
                return
        st.success("Traitement terminé.")
        if isinstance(result, dict):
            st.json(result, expanded=False)


def trend(frame, x, y, label, color="#007f70", kind="line"):
    import plotly.express as px
    builder = px.line if kind == "line" else px.bar
    options = {"markers": True} if kind == "line" else {}
    chart = builder(frame, x=x, y=y, labels={x: "", y: label}, color_discrete_sequence=[color], **options)
    chart.update_layout(margin=dict(l=6, r=6, t=8, b=8), height=300, hovermode="x unified")
    st.plotly_chart(chart, width="stretch")
