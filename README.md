# AniData Lab

Pipeline de données complet sur un catalogue d'animes : de l'ingestion
multi-format jusqu'aux tableaux de bord, le tout orchestré et conteneurisé.

> Projet réalisé pendant le Bachelor Data & IA (HETIC).

---

## Ce que fait le projet

Les données brutes arrivent en trois formats différents (CSV, JSON, XML).
Le pipeline les normalise, les nettoie, en dérive de nouvelles variables,
valide le résultat, détecte les anomalies, puis indexe le tout dans
Elasticsearch pour être exploré sous Grafana.

```
       CSV / JSON / XML
               │
      ┌────────▼────────┐
      │ multi_source    │  détection du format, puis branche
      │ _ingest         │  vers le convertisseur adapté
      └────────┬────────┘
               │
      ┌────────▼────────┐
      │  anidata_etl    │  audit → nettoyage → features → validation
      └────────┬────────┘
               │
      ┌────────▼────────┐        ┌──────────────────┐
      │ anomaly_detector│───────►│  Elasticsearch   │───► Grafana
      └─────────────────┘        └──────────────────┘
```

## Les trois DAG Airflow

| DAG | Rôle |
|---|---|
| `multi_source_ingest` | Détecte le format du fichier source et branche vers le bon convertisseur (XML ou JSON). Passe le chemin du CSV produit au DAG suivant via XCom, puis le déclenche. |
| `anidata_etl` | Le pipeline principal : audit, nettoyage, feature engineering, validation. |
| `anomaly_detector` | Déclenché à la fin de l'ETL. Applique quatre familles de règles métier et produit un rapport. |

Le branchement du premier DAG utilise un `BranchPythonOperator` avec
`trigger_rule='one_success'` sur la tâche de convergence : peu importe la
branche empruntée, la suite s'exécute une fois et une seule.

## Les étapes du pipeline

| Script | Ce qu'il fait |
|---|---|
| `01_audit.py` | État des lieux du jeu brut : volumétrie, valeurs manquantes, types, distributions. Produit des graphiques d'audit. |
| `03_nettoyage.py` | Normalisation des types, traitement des manquants et des valeurs aberrantes. |
| `04_feature_engineering.py` | Dérive les variables utiles à l'analyse (ratios d'engagement, agrégats). |
| `05_validation.py` | Contrôles bloquants sur le jeu final : si une assertion échoue, le pipeline s'arrête. |
| `06_indexation_elasticsearch.py` | Indexation en masse via l'API `helpers` du client Elasticsearch. |

## Détection d'anomalies

Quatre familles de règles, appliquées sur le jeu validé :

1. **Scores aberrants** — valeurs impossibles et points extrêmes statistiques
2. **Engagement incohérent** — taux d'abandon et score qui se contredisent
3. **Avis suspects** — comportements de notation anormaux
4. **Incohérences internes** — valeurs impossibles au regard des autres champs

Le rapport part dans `output/rapport_anomalies.json`, et les anomalies sont
indexées pour être visibles dans les tableaux de bord.

## Stack

| Brique | Rôle |
|---|---|
| **Airflow** | Orchestration des trois DAG |
| **Elasticsearch** | Index de recherche et d'agrégation |
| **Logstash** | Pipeline d'ingestion (`elk/logstash/pipeline/anime.conf`) |
| **Grafana** | Tableaux de bord (provisionnés automatiquement) |
| **PostgreSQL** | Base de métadonnées d'Airflow |
| **pandas / numpy** | Traitement des données |

Tout tourne sous Docker Compose.

## Lancer le projet

### Prérequis

- Docker Desktop
- 8 Go de RAM disponibles, 10 Go de disque
- Python 3.10+ en local pour les notebooks

### Démarrage

```bash
cd "Projet 23-03/anidata-lab"

# Linux / macOS
chmod +x start.sh && ./start.sh

# Windows
start.bat

# ou directement
docker compose up -d
```

### Les services

| Service | Adresse |
|---|---|
| Grafana | http://localhost:3000 |
| Airflow | http://localhost:8080 |
| Elasticsearch | http://localhost:9200 |

Les identifiants sont dans le fichier `.env` — ce sont des mots de passe
de laboratoire local, à remplacer avant tout déploiement réel.

### Les données

Le jeu de données source n'est pas versionné (plusieurs centaines de
méga-octets). Il provient de
[Anime Recommendation Database 2020](https://www.kaggle.com/datasets/hernan4444/anime-recommendation-database-2020)
et se place dans `Projet 23-03/anidata-lab/data/raw/`.

## Structure

```
.
├── Projet 23-03/anidata-lab/
│   ├── airflow/
│   │   ├── dags/            Les trois DAG
│   │   └── scripts/         Les étapes du pipeline
│   ├── notebooks/           Exploration, pas à pas
│   ├── elk/logstash/        Pipeline Logstash
│   ├── output/              Jeux produits et rapports
│   ├── docker-compose.yml
│   └── start.sh / start.bat
└── grafana-config/          Provisionnement Grafana
    ├── dashboards/
    └── provisioning/
```

## Ce que j'en retiens

Chaque brique fonctionne seule ; la difficulté est de les faire tourner
ensemble. Le branchement conditionnel, le passage de valeurs entre DAG par
XCom, et les contrôles bloquants en fin de chaîne sont les trois choses que
ce projet m'a vraiment apprises.
