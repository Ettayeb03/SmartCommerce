import json

import streamlit as st

from machine_learning.recommendation import for_customer, train
from ui import export_button, intro, model_status, relational, run_action

intro("Recommandations", "Obtenez des suggestions fondées sur les achats ou la popularité du catalogue.")
top = st.radio("Produits à afficher", (5, 10), horizontal=True)
if st.session_state["role"] == "admin":
    run_action("Entraîner ALS", lambda: train(top), "recommendation-train")
clients = relational("SELECT customer_id FROM customers ORDER BY customer_id LIMIT 150")
a, b = st.columns(2)
selected = a.selectbox("Client", ("", *clients["customer_id"]), format_func=lambda x: x or "Nouveau client")
entered = b.text_input("Code client exact").strip()
customer = entered or selected or None
frame, method = for_customer(customer, top)
st.subheader(method)
if frame.empty:
    st.info("Aucun produit disponible pour cette sélection.")
else:
    st.dataframe(frame, hide_index=True)
    export_button(frame, "Recommandations produit", "recommandations")
if customer:
    st.subheader("Historique des achats")
    history = relational("""SELECT o.order_date,p.product_name,i.quantity,i.unit_price,o.status
        FROM orders o JOIN order_items i ON i.order_id=o.order_id JOIN products p ON p.product_id=i.product_id
        WHERE o.customer_id=? ORDER BY o.order_date DESC LIMIT 100""", (customer,))
    st.dataframe(history, hide_index=True)
logs = model_status("MLlib ALS implicite")
success = logs[logs["status"] == "success"]
if not success.empty:
    metric = json.loads(success.iloc[0]["details"])
    with st.expander(f"Évaluation chronologique à K={metric['k']}"):
        for widget, field, title in zip(st.columns(4), ("precision", "recall", "ndcg", "coverage"),
                                       ("Precision@K", "Recall@K", "NDCG@K", "Couverture")):
            value = metric[field]
            widget.metric(title, f"{value:.3f}" if value is not None else "Non calculable")
        st.caption(f"{metric['users']} clients avec au moins un nouvel achat dans la période de test.")
