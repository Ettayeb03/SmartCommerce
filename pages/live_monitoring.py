from threading import Event, Thread

import pandas as pd
import streamlit as st

from streaming.simulator import simulate
from streaming.stream_processor import start
from ui import fmt, intro, relational, trend

intro("Suivi en temps réel", "Suivez les transactions simulées traitées par Structured Streaming.")


@st.cache_resource
def state():
    return {"query": None, "simulator": None, "stop": Event(), "error": None}


def worker(count, interval):
    try:
        simulate(count, interval, stop=live["stop"])
    except Exception as error:
        live["error"] = str(error)


live = state()
if st.session_state["role"] == "admin":
    with st.expander("Flux et simulation", expanded=True):
        a, b, c = st.columns(3)
        if a.button("Démarrer le flux Spark", type="primary"):
            try:
                if not live["query"] or not live["query"].isActive:
                    live["query"] = start()
            except Exception as error:
                st.error(str(error))
        if b.button("Arrêter le flux Spark") and live["query"] and live["query"].isActive:
            live["query"].stop()
        if c.button("Arrêter la simulation"):
            live["stop"].set()
        a, b, c = st.columns(3)
        count = a.number_input("Nombre de transactions", 1, 10000, 30)
        interval = b.number_input("Intervalle (secondes)", .1, 60., 1., .1)
        if c.button("Lancer le simulateur"):
            if live["simulator"] and live["simulator"].is_alive():
                st.info("Une simulation est déjà active.")
            else:
                live["error"] = None
                live["stop"].clear()
                live["simulator"] = Thread(target=worker, args=(count, interval), daemon=True)
                live["simulator"].start()


@st.fragment(run_every=4)
def live_data():
    query = live["query"]
    if query:
        if query.isActive:
            st.success("Flux Spark actif")
        else:
            error = query.exception()
            if error:
                st.error(f"Flux interrompu. {error}")
            else:
                st.info("Flux Spark arrêté.")
    if live["error"]:
        st.error(live["error"])
    kpi = relational("""SELECT COUNT(*) AS total,
       COALESCE(SUM(CASE WHEN is_valid=0 THEN 1 ELSE 0 END),0) AS rejected,
       COALESCE(SUM(amount),0) AS revenue, COALESCE(SUM(quantity),0) AS units FROM stream_events""").iloc[0]
    for column, (label, value) in zip(st.columns(4), (
        ("Transactions reçues", kpi["total"]), ("Rejets", kpi["rejected"]),
        ("Montant net", kpi["revenue"]), ("Unités nettes", kpi["units"]),
    )):
        column.metric(label, fmt(value, 2 if label == "Montant net" else 0))
    windows = relational("SELECT * FROM stream_windows ORDER BY window_start DESC LIMIT 120").sort_values("window_start")
    if not windows.empty:
        windows["revenue"] = pd.to_numeric(windows["revenue"])
        trend(windows, "window_start", "revenue", "Montant net par minute")
        st.dataframe(windows, hide_index=True)
    st.subheader("Transactions les plus récentes")
    events = relational("""SELECT event_id,event_time,received_at,product_id,status,quantity,amount,rejection
                           FROM stream_events ORDER BY received_at DESC,event_id DESC LIMIT 50""")
    if not events.empty:
        delta = pd.to_datetime(events["received_at"]) - pd.to_datetime(events["event_time"])
        events["latence_secondes"] = delta.dt.total_seconds()
    st.dataframe(events, hide_index=True)
    if query and query.lastProgress:
        with st.expander("Dernier micro-lot Spark"):
            st.json(query.lastProgress, expanded=False)


live_data()
