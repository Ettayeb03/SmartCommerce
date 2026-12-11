# Résultats vérifiés

- Recette PostgreSQL 17 et Spark 4.2.0 avec le jeu simulé de 90 jours. Le JSON contient les volumes, les métriques et les vérifications du flux.
- Import intégral du classeur UCI en SQLite et Parquet isolés. Les deux feuilles totalisent 1 067 371 lignes brutes.
- Imports JSON et Parquet sur fichiers de recette. Les montants, statuts et détections de doublons ont été contrôlés.
- Benchmark Spark sur simulation. Les plans et mesures détaillées précisent les variantes.
- Archive de modèles MLlib entraînés sur la simulation, avec les index ALS et les sorties Parquet. Elle contient les objets de recette. La CLI permet de réentraîner les modèles et de publier les résultats sur votre base.
- Archive d’exemple des trois exports CSV de GraphX pour le même scénario.
