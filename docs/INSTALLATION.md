# Installation et exploitation locale

## Environnement

Python 3.13, Java 21, PostgreSQL 17 et Git. La configuration Scala repose sur Scala 2.13.18 et sbt 1.11.7. Les versions Python de premier niveau figurent dans `requirements.txt`. Aucune infrastructure distante n’est requise après installation et téléchargement éventuel des données.

Sur Windows, configurez `JAVA_HOME`, Hadoop local (`HADOOP_HOME` et son dossier `bin` sur le PATH) et vérifiez `java -version` et `winutils.exe`. Utilisez des binaires locaux de confiance correspondant au Hadoop embarqué dans Spark. Si vous exécutez depuis un environnement verrouillé, utilisez un terminal normal disposant des droits sur le dossier `var`, où Hadoop écrit ses sorties temporaires. Sous Linux, activez l’environnement avec `source .venv/bin/activate`.

## PostgreSQL

Depuis une session locale `psql` disposant des droits de création :

```sql
CREATE ROLE smartcommerce LOGIN;
\password smartcommerce
CREATE DATABASE smartcommerce OWNER smartcommerce;
```

Lancez `python cli.py configure-db` dans PowerShell et saisissez le mot de passe PostgreSQL de ce rôle. La commande vérifie la connexion avant d’enregistrer `.env` et encode les caractères réservés. Si vous indiquez `DATABASE_URL` manuellement dans `.env`, encodez les caractères réservés du mot de passe. `python cli.py init` applique `database/schema.sql` puis `database/seed.sql`. Le premier compte s’inscrit via `python cli.py user admin admin@example.test`. Pour SQLite, utilisez une base distincte avec `DATABASE_URL=sqlite:///` et `SC_DATA_DIR` adapté. La valeur par défaut, sans fichier `.env`, est une base de démonstration SQLite.

## Commandes

| Action | Commande |
|---|---|
| Démo reproductible | `python cli.py demo` |
| Import | `python cli.py import "chemin/transactions.csv"` |
| Actualiser Silver et Gold | `python cli.py publish` |
| Segmentation | `python cli.py segment` |
| Recommandation | `python cli.py recommend --top 5` |
| Prévision produit | `python cli.py forecast product_id P01 --days 7` |
| Prévision catégorie | `python cli.py forecast category_id <code> --days 30` |
| Lire les fichiers existants puis terminer | `python cli.py stream --available` |
| Lire en continu | `python cli.py stream` |
| Simuler des fichiers | `python cli.py simulate --count 25 --interval 1` |
| Calculer GraphX | `python cli.py graph` |
| Mesurer Spark | `python cli.py benchmark var/demo/smartcommerce-demo.csv --repeats 3` |
| Interface | `python -m streamlit run app.py` |

Utilisez un seul lecteur Streaming par répertoire de checkpoints, via la CLI ou l’interface. Pour un essai sur une machine modeste, ajustez `SPARK_MASTER=local[2]`, `SPARK_SHUFFLE_PARTITIONS=4` et `SPARK_DRIVER_MEMORY=2g`. Le port de diagnostic Spark UI est affiché pendant le benchmark, habituellement 4040. La table `processing_logs` conserve l’état, la durée, le volume et l’erreur éventuelle.

### Module Scala indépendant

`python cli.py graph --prepare-only` retourne le dossier Parquet et la destination prévus. Depuis `graphx`, lancez `sbt 'runMain smartcommerce.GraphAnalysis "ENTREE" "SORTIE"'` avec les chemins absolus. Le même module se lance sans sbt via `python cli.py graph`, avec le compilateur Scala et les bibliothèques du PySpark installé. Le calcul exporte `vertices`, `edges` et `co_purchase`. Pour publier un export sbt à l’emplacement préparé, exécutez `python -c "from services.graph_service import publish_graph; publish_graph('VERSION')"` depuis la racine.

### Sauvegarde et restauration

Pour une sauvegarde cohérente, arrêtez les imports, la simulation et le streaming. Sauvegardez PostgreSQL avec `pg_dump -Fc -h 127.0.0.1 -U smartcommerce -f sauvegarde.dump smartcommerce`, puis copiez le dossier `SC_DATA_DIR` complet. Pour SQLite, arrêtez également l’application avant de copier le dossier. Conservez les données et la configuration dans des emplacements protégés.

Restaurez dans une base vide avec `pg_restore --no-owner -h 127.0.0.1 -U smartcommerce -d smartcommerce sauvegarde.dump`. Restaurez le dossier de données et relancez l’application. La reprise du flux nécessite le même dossier Bronze JSON, le checkpoint correspondant et la table `stream_events`. Un identifiant déjà persisté ne recrée ni commande ni décrément de stock.
