import json

import pandas as pd
import streamlit as st

from machine_learning.demand_forecasting import train
from ui import export_button, intro, model_status, relational, run_action, trend

intro("Prévisions de demande", "Comparez les modèles à 7 ou 30 jours sur l’historique importé.")
a, b, c = st.columns([1, 2, 1])
level = a.radio("Niveau", ("product_id", "category_id"),
                format_func=lambda x: {"product_id": "Produit", "category_id": "Catégorie"}[x])
entity = ("products", "product_name") if level == "product_id" else ("categories", "category_name")
options = relational(f"SELECT {level}, {entity[1]} FROM {entity[0]} ORDER BY {entity[1]} LIMIT 500")
labels = dict(zip(options[level], options[entity[1]]))
selected = b.selectbox("Série", tuple(labels), format_func=lambda key: labels.get(key, key))
typed = b.text_input("Code exact de la série").strip()
key = typed or selected
horizon = c.radio("Horizon", (7, 30), format_func=lambda d: f"{d} jours")
if not key:
    st.info("Le catalogue ne contient aucun produit ou catégorie.")
    st.stop()
if st.session_state["role"] == "admin":
    run_action("Entraîner et prévoir", lambda: train(level, key, horizon), "forecast-train")
actual_scope = "i.product_id" if level == "product_id" else "product.category_id"
results = relational(f"""SELECT f.prediction_date,f.predicted_quantity,
      COALESCE(f.actual_quantity, CASE WHEN f.prediction_date <= (SELECT MAX(SUBSTR(order_date,1,10)) FROM orders WHERE source<>'stream-simulé')
        THEN COALESCE((SELECT SUM(i.quantity) FROM orders o
          JOIN order_items i ON o.order_id=i.order_id JOIN products product ON product.product_id=i.product_id
          WHERE o.status='completed' AND o.source<>'stream-simulé' AND i.quantity>0 AND {actual_scope}=?
          AND o.order_date>=f.prediction_date AND SUBSTR(o.order_date,1,10)=f.prediction_date),0) END) AS actual_quantity,
      f.model_name,f.generated_at
    FROM sales_predictions f WHERE f.{level}=? AND f.horizon=? ORDER BY f.prediction_date LIMIT ?""",
    (key, key, horizon, horizon))
if results.empty:
    st.info("Aucune prévision enregistrée pour cette série.")
else:
    results["predicted_quantity"] = pd.to_numeric(results["predicted_quantity"])
    st.caption(f"{len(results)} jours disponibles · Modèle retenu : {results.iloc[0]['model_name']}")
    trend(results, "prediction_date", "predicted_quantity", "Quantité prévue (unités)")
    st.dataframe(results, hide_index=True)
    export_button(results, "Prévision de demande", "previsions")
logs = model_status("MLlib prévision de la demande")
for _, row in logs[logs["status"] == "success"].iterrows():
    details = json.loads(row["details"])
    if details["level"] == level and details["key"] == key and details["horizon"] == horizon:
        st.subheader("Évaluation chronologique")
        st.caption(f"Coupure le {details['cutoff']} · Horizon évalué : {details['horizon']} jours.")
        st.dataframe(pd.DataFrame(details["metrics"]).T, column_config={"wape": st.column_config.NumberColumn(format="percent")})
        break
