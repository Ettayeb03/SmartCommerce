import pandas as pd
import plotly.express as px
import streamlit as st

from config.database import connect
from machine_learning.segmentation import train
from ui import export_button, intro, relational, run_action

intro("Segments clients", "Explorez les profils de récence, fréquence et montant obtenus avec K-Means.")
if st.session_state["role"] == "admin":
    run_action("Entraîner la segmentation", train, "segments-train")
with st.expander("Répertoire des clients"):
    search = st.text_input("Rechercher un identifiant client ou un pays").strip().lower()
    terms = ("%" + search + "%", "%" + search + "%")
    where = "LOWER(customer_id) LIKE ? OR LOWER(country) LIKE ?"
    with connect() as db:
        client_count = db.value(f"SELECT COUNT(*) FROM customers WHERE {where}", terms)
        directory_page = st.number_input("Page du répertoire", min_value=1,
                                         max_value=max(1, (client_count + 99) // 100), value=1)
        clients = db.frame(f"SELECT customer_id,country,registration_date FROM customers WHERE {where} "
                           "ORDER BY customer_id LIMIT 100 OFFSET ?", (*terms, (directory_page - 1) * 100))
    st.caption(f"{client_count} client(s) correspondent à la recherche.")
    st.dataframe(clients, hide_index=True)
    export_button(clients, "Répertoire des clients", "repertoire-clients")
with connect() as db:
    version, score = db.meta("segments_version"), db.meta("segments_silhouette")
if not version:
    st.info("Lancez l’entraînement K-Means depuis un compte administrateur.")
    st.stop()
if score:
    st.metric("Indice de silhouette", f"{float(score):.3f}")
summary = relational("""SELECT segment_name,COUNT(*) AS clients,AVG(recency) AS recence_moyenne,
    AVG(frequency) AS frequence_moyenne,AVG(monetary) AS montant_moyen
    FROM customer_segments WHERE model_version=? GROUP BY segment_name ORDER BY clients DESC""", (version,))
st.dataframe(summary, hide_index=True)
segment = st.selectbox("Segment", ("", *summary["segment_name"]), format_func=lambda x: x or "Tous")
client = st.text_input("Code client exact").strip()
parameters = (version, segment, segment, client, client)
where = "model_version=? AND (?='' OR segment_name=?) AND (?='' OR customer_id=?)"
with connect() as db:
    count = db.value(f"SELECT COUNT(*) FROM customer_segments WHERE {where}", parameters)
    page = st.number_input("Page", min_value=1, max_value=max(1, (count + 99) // 100), value=1)
    frame = db.frame(f"""SELECT customer_id,recency,frequency,monetary,cluster_id,segment_name
       FROM customer_segments WHERE {where} ORDER BY monetary DESC, customer_id LIMIT 100 OFFSET ?""",
                     (*parameters, (page - 1) * 100))
frame["monetary"] = pd.to_numeric(frame["monetary"])
st.plotly_chart(px.scatter(frame, x="recency", y="monetary", color="segment_name", size="frequency",
                           hover_name="customer_id", labels={"recency": "Récence (jours)", "monetary": "Montant",
                                                             "segment_name": "Segment"}))
st.dataframe(frame, hide_index=True)
export_button(frame, "Segments clients — page filtrée", "segments")
