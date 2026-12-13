# SmartCommerce

**Analyse des ventes en ligne avec Apache Spark et Streamlit**

Quels produits les clients achètent-ils ensemble ? Quels articles risquent de manquer la semaine prochaine ? SmartCommerce permet d’explorer ces questions sur un poste local, depuis les transactions jusqu’aux prévisions de demande.

| Question | Méthode | Vue dans Streamlit |
| --- | --- | --- |
| Comment évoluent les ventes ? | Spark SQL, DataFrames et RDD | Tableau de bord et analyse des ventes |
| Quels clients ont des comportements proches ? | K-Means et recommandations ALS | Segments clients et recommandations |
| Quels produits sont achetés ensemble ? | Scala, GraphX et PageRank | Graphes |
| Comment anticiper une rupture ? | Prévisions à 7 ou 30 jours et seuils de stock | Prévisions de demande et alertes |
| Que se passe-t-il pendant une vente ? | Structured Streaming sur événements simulés | Suivi en temps réel |

[Guide d’installation](docs/INSTALLATION.md) · [Notebook Spark](notebooks/analyse_spark.ipynb) · [Interface](app.py) · [Commandes](cli.py)

## Démarrer

Prérequis de référence : Python 3.13, Java 21, PostgreSQL 17, Spark 4.2.0 et Scala 2.13.18. Sur Windows, configurez aussi Hadoop local si Spark l’exige. [Guide d’installation et de restauration](docs/INSTALLATION.md).

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

Pour une démonstration locale, SQLite est utilisé par défaut en l’absence de configuration. Dans ce cas, passez directement à la commande `python cli.py user admin admin@example.test`.

Pour PostgreSQL, créez le rôle et la base PostgreSQL selon le guide. La commande `configure-db` saisit le mot de passe et initialise la base :

```powershell
python cli.py configure-db
python cli.py user admin admin@example.test
python cli.py demo
python -m streamlit run app.py
```

Ouvrez [SmartCommerce sur localhost:8501](http://localhost:8501). La commande de création de compte saisit le mot de passe de manière interactive.

## Parcours de démonstration

1. Connectez-vous en administrateur. Comparez les KPI de deux périodes et filtrez par produit, pays ou catégorie.
2. Entraînez K-Means et ALS depuis **Comptes et traitements**. Consultez les segments, métriques et recommandations.
3. Depuis **Prévisions de demande**, choisissez un produit ou une catégorie et un horizon de 7 ou 30 jours.
4. Dans **Suivi en temps réel**, démarrez le flux Spark, puis lancez le simulateur. Arrêtez et relancez le flux pour observer sa reprise.
5. Dans **Graphes**, calculez le graphe Scala et explorez les arêtes, les coachats et PageRank.
6. Dans **Stocks et alertes**, évaluez les seuils et traitez une alerte. Utilisez **Exporter** pour les données affichées.
7. Créez un compte analyste depuis **Comptes et traitements** pour vérifier les droits de consultation.

## Données et recettes

Le générateur local utilise une graine fixe et des références fictives. Les stocks, coûts et événements live sont simulés. Le classeur public Online Retail II est également lisible, avec ses deux feuilles. Il reste soumis à la validation pédagogique prévue dans le cahier des charges. [Source UCI, Daqing Chen, CC BY 4.0](https://archive.ics.uci.edu/dataset/502/online%2Bretail%2Bii).

```powershell
python cli.py import 'C:\donnees\online_retail_II.xlsx' --origin uci
python cli.py benchmark var/demo/smartcommerce-demo.csv --repeats 3
python -m pytest -q
```

Utilisez une base distincte pour chaque jeu de données si leurs devises ou identifiants se recouvrent. La recette complète nécessite une base de test vide et `SC_FULL_TEST=1`.
