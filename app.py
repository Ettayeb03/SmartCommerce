#python -m streamlit run app.py
#http://127.0.0.1:8502

import streamlit as st

from config.database import create_schema
from services.auth_service import authenticate, get_user

st.set_page_config(page_title="SmartCommerce", page_icon="📊", layout="wide")
st.markdown("""
<style>
.block-container{padding-top:2.35rem;max-width:1400px}
[data-testid="stMetric"]{border:1px solid #bfd7d4;border-radius:14px;padding:1rem;background:rgba(19,151,128,.06)}
[data-testid="stSidebar"]{border-right:1px solid #bfd7d4}
[data-testid="stSidebarNav"]{padding-top:.25rem}
</style>
""", unsafe_allow_html=True)


@st.cache_resource
def initialize():
    create_schema()
    return True


try:
    initialize()
except Exception as error:
    st.error(f"Connexion au stockage impossible. Vérifiez la configuration locale. {error}")
    st.stop()

user = get_user(st.session_state["user_id"]) if "user_id" in st.session_state else None
if not user:
    st.navigation([st.Page(lambda: None, title="Connexion", default=True)], position="hidden")
    left, _ = st.columns([1, 1.1])
    with left:
        st.title("SmartCommerce")
        st.write("Plateforme décisionnelle pour le commerce électronique")
        with st.form("login"):
            username = st.text_input("Identifiant", autocomplete="username")
            password = st.text_input("Mot de passe", type="password", autocomplete="current-password")
            if st.form_submit_button("Se connecter", type="primary"):
                user_id = authenticate(username, password)
                if user_id:
                    st.session_state["user_id"] = user_id
                    st.rerun()
                st.error("Identifiant, mot de passe ou compte invalide.")
    st.stop()

st.session_state["role"] = user["role"]
with st.sidebar:
    st.markdown("### SmartCommerce")
    st.caption(f"{user['username']} · " + ("Administration" if user["role"] == "admin" else "Analyse commerciale"))
    if st.button("Se déconnecter", key="logout"):
        st.session_state.clear()
        st.rerun()

navigation = {
    "Ventes": [
        st.Page("pages/dashboard.py", title="Tableau de bord", default=True),
        st.Page("pages/sales_analysis.py", title="Analyse des ventes"),
    ],
    "Clients et demande": [
        st.Page("pages/customer_segments.py", title="Segments clients"),
        st.Page("pages/recommendations.py", title="Recommandations"),
        st.Page("pages/predictions.py", title="Prévisions de demande"),
        st.Page("pages/graph_analysis.py", title="Graphes"),
    ],
    "Opérations": [
        st.Page("pages/live_monitoring.py", title="Suivi en temps réel"),
        st.Page("pages/alerts.py", title="Stocks et alertes"),
    ],
}
if user["role"] == "admin":
    navigation["Administration"] = [
        st.Page("pages/data_management.py", title="Gestion des données"),
        st.Page("pages/administration.py", title="Comptes et traitements"),
    ]
st.navigation(navigation).run()
