from datetime import timedelta

import streamlit as st

from config.database import connect
from pipelines.dataframe_processing import current_facts
from pipelines.spark_sql import filtered, sales_tables
from ui import filters, fmt, intro, pandas_limited, trend


@st.cache_data(ttl=120, max_entries=48, show_spinner="Calcul des ventes avec Spark SQL…")
def analysis(revision, selected, grain):
    facts = current_facts()
    frame = filtered(facts, *selected)
    tables = sales_tables(frame, grain)
    start, end, *other = selected
    length = (end - start).days + 1
    prior = filtered(facts, start - timedelta(days=length), start - timedelta(days=1), *other)
    previous = sales_tables(prior, grain)["kpi"].first()
    return ({name: pandas_limited(table, 750 if name == "series" else 200) for name, table in tables.items()},
            previous.asDict())


intro("Analyse des ventes", "Comparez les périodes et explorez les ventes par produit, catégorie et pays.")
selected = filters("sales")
grain = st.radio("Périodicité", ("jour", "mois", "année"), horizontal=True, format_func=str.capitalize)
with connect() as db:
    revision = db.meta("revision")
tables, previous = analysis(revision, selected, grain)
current = tables["kpi"].iloc[0]
past = float(previous["chiffre_affaires"] or 0)
change = (float(current["chiffre_affaires"]) - past) / abs(past) if past else None
left, right = st.columns(2)
left.metric("Chiffre d’affaires net", fmt(current["chiffre_affaires"], 2),
            f"{change:+.1%}" if change is not None else None)
right.metric("Période précédente de même durée", fmt(past, 2))
st.caption("La colonne du chiffre d’affaires précédent porte sur l’intervalle affiché immédiatement antérieur.")
trend(tables["series"], "periode", "chiffre_affaires", "Chiffre d’affaires net")
products, categories, countries, returns, season = st.tabs(["Produits", "Catégories", "Pays", "Retours", "Saisonnalité"])
with products:
    st.dataframe(tables["products"], hide_index=True)
with categories:
    trend(tables["categories"], "category", "chiffre_affaires", "Chiffre d’affaires net", kind="bar")
    st.dataframe(tables["categories"], hide_index=True)
with countries:
    st.dataframe(tables["countries"], hide_index=True)
with returns:
    trend(tables["series"], "periode", "retours", "Quantités retournées", kind="bar")
    st.dataframe(tables["series"], hide_index=True)
with season:
    trend(tables["seasonality"], "mois", "chiffre_affaires", "Chiffre d’affaires net", kind="bar")
