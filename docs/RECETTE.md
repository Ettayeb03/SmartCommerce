# Matrice des exigences et recette

| Exigence | Parcours de vérification |
|---|---|
| BF01 | Créer deux comptes, vérifier la connexion, la déconnexion, la désactivation et la navigation par rôle. |
| BF02 | Importer CSV, JSON, Parquet puis vérifier pagination, recherche, filtre exact, CRUD et protection des références. Le classeur UCI utilise le format XLSX. |
| BF03 | Vérifier les quantités, dates et statuts, puis comparer les lignes Silver et les statistiques de rejet. Le notebook compare aussi RDD et DataFrames. |
| BF04 | Comparer les KPI Spark aux agrégations indépendantes de PostgreSQL et filtrer période, produit, catégorie et pays. |
| BF05 | Basculer entre jour, mois et année, contrôler les classements, les retours et la période précédente. |
| BF06 | Entraîner RFM, vérifier le score de silhouette, la taille des groupes et l’export. |
| BF07 | Entraîner ALS, tester un client identifié et un nouveau client. Examiner Precision, Recall, NDCG et couverture. |
| BF08 | Comparer la prévision naïve et les trois modèles. Vérifier 7 jours par produit et 30 jours par catégorie. |
| BF09 | Simuler deux rafales, relancer Structured Streaming avec le même checkpoint et contrôler les doublons, rejets et fenêtres. |
| BF10 | Exécuter le projet Scala, vérifier les trois exports et consulter les deux réseaux dans PyVis. |
| BF11 | Abaisser un stock sous le seuil, évaluer les alertes, puis vérifier la transition vers l’état traité. |
| BF12 | Télécharger les KPI, clients, segments, recommandations, prévisions et alertes. Ouvrir les sorties CSV, Excel et PDF. |

## Tests automatisés

`python -m pytest -q tests/test_core.py` vérifie les rôles, le CRUD, les alertes, la préparation RDD, les exports et la connexion Streamlit.

Avec une base vide dédiée et un `SC_DATA_DIR` neuf, réglez `SC_FULL_TEST=1` et lancez `python -m pytest -vv -s tests/test_integration.py`. La recette couvre l’import/rejeu, les KPI, les filtres, MLlib, GraphX, les fenêtres et la reprise du flux. Les [résultats](resultats/) et le [rapport final](SmartCommerce_Rapport_final.pdf) documentent les essais exécutés. Le contrôle d’interface avec des données de recette a chargé les dix pages Streamlit.

## Mesure Spark

Lancez une mesure sur données identiques, avec au moins trois répétitions si le temps le permet. Le benchmark consigne les temps individuels, la médiane, le volume, le pic RSS échantillonné de la JVM et de ses enfants, et les plans initial et optimisé. Les comparaisons utilisent le même filtre sur pays et quantités positives. Lisez les résultats avec le contexte du volume, du cache et du parallélisme. Un gain négatif correspond à une exécution plus lente dans l’essai observé.
