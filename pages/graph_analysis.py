from html import escape

import streamlit as st
import streamlit.components.v1 as components

from services.graph_service import graph_frame, run_graph
from ui import intro, run_action

intro("Graphes", "Explorez les relations clients-produits et les produits fréquemment achetés ensemble.")
if st.session_state["role"] == "admin":
    run_action("Calculer le graphe Scala", run_graph, "run-graphx")
try:
    nodes = graph_frame("vertices")
except Exception as error:
    st.error(str(error))
    st.stop()
if nodes is None:
    st.info("Le module Scala GraphX doit produire un premier export.")
    st.stop()
network, ranking, baskets = st.tabs(["Réseau clients-produits", "Degré et PageRank", "Coachats"])
with ranking:
    st.dataframe(nodes, hide_index=True)
with baskets:
    pairs = graph_frame("co_purchase")
    st.dataframe(pairs, hide_index=True)
with network:
    type_graph = st.radio("Relations", ("Clients-produits", "Coachats"), horizontal=True)
    limit = st.slider("Nombre maximal de liens", 10, 120, 50, 10)
    try:
        from pyvis.network import Network
        graph = Network(height="560px", width="100%", bgcolor="#edf4f2", font_color="#18312d",
                        cdn_resources="in_line", notebook=False)
        edges = graph_frame("edges", limit) if type_graph == "Clients-produits" else pairs.head(limit)
        columns = ("origin", "target", "weight") if type_graph == "Clients-produits" else ("product_a", "product_b", "baskets")
        for _, row in edges.iterrows():
            start, end, weight = (row[key] for key in columns)
            for key in (str(start), str(end)):
                color = "#3467ab" if key.startswith("C:") else "#007d6d"
                graph.add_node(key, label=key.split(":", 1)[-1], title=escape(key), color=color)
            graph.add_edge(str(start), str(end), value=float(weight), title=str(weight))
        graph.barnes_hut()
        components.html(graph.generate_html(), height=580)
    except ImportError:
        st.warning("La visualisation intégrée nécessite le paquet PyVis.")
