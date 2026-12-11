# SmartCommerce

Plateforme décisionnelle locale pour les ventes en ligne. Elle associe Spark RDD, DataFrames, SQL, MLlib, Structured Streaming et Scala GraphX à un stockage Parquet/PostgreSQL et à une interface Streamlit. Le cahier des charges original figure dans [docs](docs/).

## Démarrer

Prérequis de référence : Python 3.13, Java 21, PostgreSQL 17, Spark 4.2.0 et Scala 2.13.18. Sur Windows, configurez aussi Hadoop local si Spark l’exige. [Guide d’installation et de restauration](docs/INSTALLATION.md).

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Créez le rôle et la base PostgreSQL selon le guide. La commande `configure-db` saisit le mot de passe et initialise la base :

```powershell
python cli.py configure-db
python cli.py user admin admin@example.test
python cli.py demo
python -m streamlit run app.py
```

Ouvrez [SmartCommerce sur localhost:8501](http://localhost:8501). La commande de création de compte saisit le mot de passe de manière interactive. Pour une démonstration autonome sur SQLite, indiquez `DATABASE_URL=sqlite:///` dans `.env`.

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

- [Installation, commandes et reprise](docs/INSTALLATION.md)
- [Architecture, UML, MCD et MLD](docs/CONCEPTION.md)
- [Couverture du cahier des charges et recette](docs/RECETTE.md)
- [Notebook d’exploration et d’optimisation](notebooks/analyse_spark.ipynb)

- [Rapport final (PDF)](docs/SmartCommerce_Rapport_final.pdf)
- [Présentation de soutenance (PowerPoint)](docs/SmartCommerce_Soutenance.pptx)
- [Résultats de recette, modèles MLlib et exports GraphX](docs/resultats/)
