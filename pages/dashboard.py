import streamlit as st

from config.database import connect
from config.settings import directory
from pipelines.dataframe_processing import current_facts
from pipelines.spark_sql import filtered, sales_tables
from ui import export_button, filters, fmt, intro, pandas_limited, trend


@st.cache_data(ttl=120, max_entries=48, show_spinner="Calcul des indicateurs Spark…")
def dashboard(revision, selection):
    facts = current_facts()
    if any(selection[2:]) or selection[:2] != bounds():
        results = sales_tables(filtered(facts, *selection))
    else:
        with connect() as db:
            root = directory("gold") / db.meta("generation")
        results = {name: facts.sparkSession.read.parquet((root / name).as_posix())
                   for name in ("kpi", "series", "products")}
    return tuple(pandas_limited(results[name], size) for name, size in (("kpi", 1), ("series", 750), ("products", 15)))


def bounds():
    from datetime import date
    with connect() as db:
        line = db.rows("SELECT MIN(order_date) AS a, MAX(order_date) AS b FROM orders")[0]
    return date.fromisoformat(line["a"][:10]), date.fromisoformat(line["b"][:10])


intro("Tableau de bord", "Suivez les ventes, l’activité client et la qualité des commandes.")
choice = filters("dashboard")
with connect() as db:
    revision = db.meta("revision")
kpis, series, ranking = dashboard(revision, choice)
if kpis.empty:
    st.info("Aucune donnée pour la période sélectionnée.")
    st.stop()
row = kpis.iloc[0]
for group in (
    (("Chiffre d’affaires net", "chiffre_affaires", 2), ("Commandes", "commandes", 0),
     ("Clients", "clients", 0), ("Quantités vendues", "quantites", 0), ("Panier moyen", "panier_moyen", 2)),
    (("Clients actifs", "clients_actifs", 0), ("Clients récurrents", "clients_recurrents", 0),
     ("Taux de retour", "taux_retour", -1), ("Taux d’annulation", "taux_annulation", -1)),
):
    for block, (title, key, digits) in zip(st.columns(len(group)), group):
        block.metric(title, fmt(row[key], digits) if digits >= 0 else fmt(row[key] * 100, 1) + " %")
st.caption("Montants en unité monétaire du jeu de données. Les retours réduisent le chiffre d’affaires net.")
left, right = st.columns([1.6, 1])
with left:
    st.subheader("Chiffre d’affaires par jour")
    trend(series, "periode", "chiffre_affaires", "Chiffre d’affaires net")
with right:
    st.subheader("Produits les mieux classés")
    trend(ranking.head(10), "product_name", "chiffre_affaires", "Chiffre d’affaires net", kind="bar")
st.dataframe(ranking, hide_index=True, width="stretch")
export_button(kpis, "Indicateurs de ventes", "kpis")
