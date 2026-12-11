import streamlit as st

from config.database import connect
from machine_learning.recommendation import train as train_als
from machine_learning.segmentation import train as train_segments
from pipelines.dataframe_processing import publish
from scripts.demo_data import demo_csv
from pipelines.ingestion import ingest
from services.auth_service import add_user, update_user
from ui import intro, relational, run_action

if st.session_state.get("role") != "admin":
    st.stop()

intro("Comptes et traitements", "Gérez les accès, lancez les traitements et consultez les journaux.")
accounts, jobs, logs = st.tabs(["Comptes", "Traitements", "Journaux"])
with accounts:
    users = relational("SELECT user_id,username,email,role,is_active,created_at FROM users ORDER BY username")
    st.dataframe(users.drop(columns=["user_id"]), hide_index=True)
    with st.form("create-user"):
        username = st.text_input("Identifiant")
        email = st.text_input("Courriel")
        password = st.text_input("Mot de passe (12 caractères ou plus)", type="password")
        role = st.selectbox("Rôle", ("analyst", "admin"))
        if st.form_submit_button("Créer le compte"):
            try:
                add_user(username, email, password, role)
            except Exception as error:
                st.error(str(error))
            else:
                st.rerun()
    others = users[users["user_id"] != st.session_state["user_id"]]
    if not others.empty:
        name = st.selectbox("Compte à modifier", others["username"])
        account = others[others["username"] == name].iloc[0]
        with st.form("update-user-" + name):
            role = st.selectbox("Rôle du compte", ("analyst", "admin"), index=int(account["role"] == "admin"))
            active = st.checkbox("Compte actif", value=bool(account["is_active"]))
            if st.form_submit_button("Mettre à jour"):
                update_user(st.session_state["user_id"], account["user_id"], role, active)
                st.rerun()
with jobs:
    run_action("Charger les données simulées", lambda: ingest(demo_csv(), "simulation"), "demo")
    run_action("Publier Silver et Gold", publish, "publish")
    run_action("Entraîner K-Means", train_segments, "kmeans")
    top = st.radio("Nombre de recommandations", (5, 10), horizontal=True)
    run_action("Entraîner ALS", lambda: train_als(top), "als")
with logs:
    search = st.text_input("Filtrer par traitement")
    result = relational("""SELECT process_name,start_time,end_time,execution_duration,processed_records,
        status,error_message,details FROM processing_logs WHERE LOWER(process_name) LIKE ? ORDER BY start_time DESC LIMIT 300""",
        ("%" + search.lower() + "%",))
    st.dataframe(result, hide_index=True)
