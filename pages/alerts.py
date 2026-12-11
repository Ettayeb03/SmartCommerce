import streamlit as st

from services.alert_service import evaluate, resolve
from ui import export_button, intro, relational, run_action

intro("Stocks et alertes", "Surveillez les seuils, les risques de rupture et les variations de ventes.")
admin = st.session_state["role"] == "admin"
if admin:
    run_action("Évaluer les alertes", evaluate, "evaluate-alerts")
stock, alerts = st.tabs(["Stocks", "Historique des alertes"])
with stock:
    st.caption("Les stocks et coûts générés automatiquement sont simulés. Les transactions diffusées ajustent le stock.")
    sku = st.text_input("Rechercher un produit ou un code").strip().lower()
    shortage = st.checkbox("Uniquement les stocks au seuil ou en dessous")
    query = """SELECT product_id,product_name,stock_quantity,minimum_stock,is_simulated FROM products
       WHERE (LOWER(product_id) LIKE ? OR LOWER(product_name) LIKE ?) """
    if shortage:
        query += " AND stock_quantity<=minimum_stock"
    data = relational(query + " ORDER BY stock_quantity,product_id LIMIT 200", ("%" + sku + "%", "%" + sku + "%"))
    st.dataframe(data, hide_index=True)
with alerts:
    status = st.selectbox("État", ("", "open", "resolved"),
                          format_func=lambda x: {"": "Tous", "open": "À traiter", "resolved": "Traitées"}[x])
    priority = st.selectbox("Priorité", ("", "high", "medium", "low"),
                            format_func=lambda x: {"": "Toutes", "high": "Élevée", "medium": "Moyenne", "low": "Faible"}[x])
    data = relational("""SELECT a.alert_id,p.product_name,a.alert_type,a.message,a.severity,a.created_at,
        a.status,a.resolved_at FROM alerts a JOIN products p ON p.product_id=a.product_id
        WHERE (?='' OR a.status=?) AND (?='' OR a.severity=?)
        ORDER BY CASE a.severity WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END,a.created_at DESC LIMIT 300""",
        (status, status, priority, priority))
    st.dataframe(data.drop(columns=["alert_id"]), hide_index=True)
    export_button(data, "Historique des alertes — sélection", "alertes")
    open_alerts = data[data["status"] == "open"]
    if admin and not open_alerts.empty:
        choices = dict(zip(open_alerts["alert_id"], open_alerts["product_name"] + " · " + open_alerts["message"]))
        selected = st.selectbox("Alerte à traiter", choices, format_func=choices.get)
        if st.button("Marquer comme traitée"):
            resolve(selected)
            st.rerun()
