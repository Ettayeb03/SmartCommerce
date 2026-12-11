from pathlib import Path
from tempfile import TemporaryDirectory

import streamlit as st

from config.settings import directory
from pipelines.ingestion import ingest
from services.data_service import ENTITIES, delete_entity, list_rows, save_entity
from ui import export_button, intro, model_status

if st.session_state.get("role") != "admin":
    st.stop()

intro("Gestion des données", "Importez les sources et administrez le référentiel commercial.")
ingestion, browser = st.tabs(["Importer", "Consulter et modifier"])
with ingestion:
    source = st.file_uploader("Fichier historique", type=["csv", "json", "parquet", "xlsx"])
    origin = st.selectbox("Origine", ("import", "uci", "simulation"))
    if st.button("Importer et publier", disabled=source is None, type="primary"):
        with TemporaryDirectory(dir=directory("tmp")) as tmp, st.spinner("Validation et traitement Spark…"):
            file = Path(tmp) / Path(source.name).name
            file.write_bytes(source.getbuffer())
            try:
                result = ingest(file, origin)
            except Exception as error:
                st.error(str(error))
            else:
                st.success(f"{result['records']} nouvelles lignes, {result['rejected']} rejets, "
                           f"{result['duplicates']} doublons dans le fichier.")
                st.json(result)
    st.subheader("Historique des imports")
    st.dataframe(model_status("Import historique"), hide_index=True)
with browser:
    table = st.selectbox("Table", list(ENTITIES), format_func={
        "customers": "Clients", "categories": "Catégories", "products": "Produits",
        "orders": "Commandes", "order_items": "Lignes de commande",
    }.get)
    cols = ENTITIES[table]
    a, b, c, d = st.columns([2, 1, 2, 1])
    search = a.text_input("Recherche")
    filter_field = b.selectbox("Champ", ("", *cols), format_func=lambda x: x or "Tous")
    filter_value = c.text_input("Valeur exacte", disabled=not filter_field)
    page = d.number_input("Page", min_value=1, value=1, step=1)
    frame, total = list_rows(table, search, page - 1, 50, filter_field, filter_value)
    st.caption(f"{total} résultat(s) · 50 lignes par page")
    st.dataframe(frame, hide_index=True)
    if table == "customers":
        export_button(frame, "Clients — page filtrée", "clients")
    mode = st.radio("Opération", ("Créer", "Modifier", "Supprimer"), horizontal=True)
    if mode == "Créer":
        previous = {}
    else:
        target = st.selectbox("Enregistrement de la page", ("", *frame[cols[0]].tolist()), key=table + "-item")
        matched = frame[frame[cols[0]] == target]
        previous = matched.iloc[0].to_dict() if not matched.empty else {}
        if not previous:
            st.info("Sélectionnez un enregistrement.")
    if mode == "Créer" or previous:
        with st.form("edit-" + table + mode):
            values = {}
            if mode != "Supprimer":
                for column in cols:
                    if column in ("subtotal", "total_amount"):
                        continue
                    value = previous.get(column)
                    if column in ("quantity", "stock_quantity", "minimum_stock", "is_simulated"):
                        values[column] = st.number_input(column, value=int(value if value is not None else (1 if column == "is_simulated" else 0)), step=1)
                    elif column in ("current_price", "purchase_cost", "unit_price"):
                        values[column] = st.number_input(column, min_value=0., value=float(value or 0), step=.01)
                    elif column == "status":
                        options = ("completed", "returned", "cancelled")
                        values[column] = st.selectbox(column, options, index=options.index(value) if value in options else 0)
                    else:
                        values[column] = st.text_input(column, value=str(value or ""), disabled=column == cols[0] and mode == "Modifier").strip() or None
            confirmed = st.checkbox("Confirmer la suppression") if mode == "Supprimer" else True
            if st.form_submit_button(mode, type="primary"):
                try:
                    if mode == "Supprimer" and confirmed:
                        delete_entity(table, previous[cols[0]])
                    elif mode != "Supprimer":
                        save_entity(table, values, create=mode == "Créer")
                    else:
                        raise ValueError("Confirmez la suppression.")
                except Exception as error:
                    st.error(f"Opération refusée. Vérifiez les champs et les relations. {error}")
                else:
                    st.rerun()
