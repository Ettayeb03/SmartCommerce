# Architecture et modèles

## Architecture de déploiement

```mermaid
flowchart LR
  subgraph poste["Poste local"]
    H["Historique CSV, JSON, Parquet ou XLSX"] --> B["Bronze et validation"]
    S["Simulateur Python"] --> J["Bronze JSON"]
    B --> P["Spark DataFrames et audit RDD"]
    J --> T["Structured Streaming"]
    P --> DB[("PostgreSQL")]
    T --> DB
    T --> CP[("Checkpoint Spark")]
    DB --> SI[("Silver Parquet par année et mois")]
    SI --> SQL["Agrégats Spark SQL"]
    SI --> ML["MLlib"]
    SI --> GX["Scala GraphX"]
    SQL --> GO[("Gold Parquet")]
    ML --> GO
    ML --> DB
    GX --> G[("Graphe CSV")]
    GO --> UI["Streamlit et Plotly"]
    DB --> UI
    G --> UI
  end
  U["Administrateur ou analyste"] --> UI
```

Les fichiers d’entrée sont archivés par empreinte SHA-256. PostgreSQL centralise les faits et les entités de référence. Un export relationnel alimente une génération Silver/Gold. Le pointeur de publication est mis à jour après écriture complète. Les modèles et résultats sont versionnés sur disque dans `var/models`. Le graphe publie ses sorties uniquement après succès des trois exports.

## UML des cas d’utilisation

```mermaid
flowchart LR
  A["Administrateur"] --> C(["Ouvrir et fermer une session"])
  L["Analyste"] --> C
  A --> M(["Gérer comptes, données et alertes"])
  A --> R(["Lancer traitements, entraînements et simulation"])
  A --> D(["Consulter et exporter les résultats"])
  L --> D
  S["Simulateur"] --> F(["Déposer les transactions JSON"])
  R --> F
```

## UML de séquence d’un micro-lot

```mermaid
sequenceDiagram
  participant Sim as Simulateur
  participant Br as Bronze JSON
  participant Sp as Structured Streaming
  participant DB as PostgreSQL
  participant CP as Checkpoint
  participant UI as Streamlit
  Sim->>Br: Déposer un fichier par renommage
  Sp->>Br: Découvrir les fichiers
  Sp->>Sp: Valider et attribuer une fenêtre
  Sp->>DB: Insérer l’identifiant et les faits dans une transaction
  alt Identifiant nouveau et valide
    Sp->>DB: Mettre à jour stock et KPI de la fenêtre
  else Déjà traité
    DB-->>Sp: Ignorer l’identifiant
  end
  Sp->>DB: Évaluer les alertes
  Sp->>CP: Enregistrer le micro-lot réussi
  UI->>DB: Consulter le suivi et l’historique
```

## MCD

```mermaid
erDiagram
  CLIENT o|--o{ COMMANDE : passe
  COMMANDE ||--o{ LIGNE : contient
  PRODUIT ||--o{ LIGNE : figure_dans
  CATEGORIE ||--o{ PRODUIT : classe
  CLIENT ||--o{ SEGMENT : est_segmenté
  CLIENT ||--o{ RECOMMANDATION : reçoit
  PRODUIT ||--o{ RECOMMANDATION : est_recommandé
  PRODUIT o|--o{ PREVISION : peut_cibler
  CATEGORIE o|--o{ PREVISION : peut_cibler
  PRODUIT ||--o{ ALERTE : déclenche
```

La commande peut rester anonyme. Une prévision vise exactement un produit ou une catégorie. Les comptes de l’interface sont indépendants des identifiants clients.

## MLD

| Relation | Clé primaire | Clés étrangères |
|---|---|---|
| users | user_id | |
| customers | customer_id | |
| categories | category_id | |
| products | product_id | category_id → categories |
| orders | order_id | customer_id → customers (facultative) |
| order_items | item_id | order_id → orders, product_id → products |
| customer_segments | segment_id | customer_id → customers |
| recommendations | recommendation_id | customer_id → customers, product_id → products |
| sales_predictions | prediction_id | product_id → products ou category_id → categories |
| alerts | alert_id | product_id → products |
| processing_logs | log_id | |
| stream_events | event_id | Identifiant de rejeu autonome |
| stream_windows | window_start | |
| metadata | key | |

Le [DDL exécutable](../database/schema.sql) complète le MLD avec les types, contraintes, index et règles de suppression.

## Règles de calcul

- Le chiffre d’affaires net additionne les sous-totaux, avec les annulations à zéro et les retours négatifs. Une commande de vente a au moins une ligne d’achat positive. Le panier moyen divise le chiffre d’affaires net par les commandes de vente. Les taux utilisent le nombre de commandes distinctes filtrées comme dénominateur.
- Les clients actifs ont un achat positif sur la période. Les clients récurrents ont au moins deux commandes de vente. Les achats anonymes alimentent les KPI de vente. RFM et ALS exigent un identifiant client.
- Le nettoyage standardise les dates, types, libellés et statuts. Il transforme les avoirs UCI préfixés par C en annulations et conserve séparément les retours reconnus. La clé d’une ligne repose sur la commande, le produit, la date, la quantité et le prix.
- La segmentation compare les centres après standardisation. Les libellés s’appuient sur le montant, la fréquence et la récence des groupes obtenus.
- ALS apprend sur les quantités positives. La séparation chronologique évalue les nouveaux achats. Le catalogue le plus populaire sert de solution de repli.
- Les prévisions utilisent une série quotidienne complétée à zéro et les informations connues à la date de référence. Les horizons futurs couvrent 7 ou 30 jours. L’historique importé alimente les modèles de demande. Les événements simulés en direct alimentent le suivi opérationnel et les stocks. Le meilleur MAE départage les modèles et la référence naïve.
- GraphX calcule degré, somme des poids, PageRank non pondéré et composantes. Les arêtes clients-produits portent la somme des quantités. Le poids des coachats est le nombre de paniers communs.
