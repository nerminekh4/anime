# AniData Lab

**Un catalogue de 17 562 animes, livré en trois formats différents, devient un jeu de données fiable et un tableau de bord, sans intervention manuelle.**

Pipeline de données complet, orchestré par Airflow et conteneurisé : ingestion multi-format, audit, nettoyage, variables dérivées, contrôles bloquants, détection d'anomalies, puis indexation dans Elasticsearch pour Grafana.

> Projet réalisé pendant le Bachelor Data & IA (HETIC), mars 2026.

## En chiffres

| | |
|---|---|
| Titres traités | **17 562** |
| Colonnes | 35 dans le brut, **49** dans le jeu final |
| Valeurs manquantes déguisées repérées | **75 470** (« Unknown », « N/A », score à 0…) |
| Contrôles de validation | **18 / 18** passent ([rapport](anidata-lab/output/rapport_validation.txt)) |
| Anomalies signalées | **8 831**, dont 1 critique et 112 avertissements ([rapport](anidata-lab/output/rapport_anomalies.json)) |

## Comment ça marche

```mermaid
flowchart LR
    A["CSV · JSON · XML"] --> B["multi_source_ingest<br/>détecte le format<br/>et convertit"]
    B --> C["anidata_etl<br/>audit → nettoyage →<br/>features → validation"]
    C --> D["anomaly_detector<br/>4 familles de règles"]
    C --> E[("Elasticsearch")]
    D --> E
    E --> F["Grafana"]
```

Trois DAG Airflow s'enchaînent :

| DAG | Rôle |
|---|---|
| `multi_source_ingest` | Détecte le format du fichier et branche vers le bon convertisseur (`BranchPythonOperator`). Passe le chemin produit au DAG suivant par XCom, puis le déclenche. |
| `anidata_etl` | Le pipeline principal : audit, nettoyage, feature engineering, validation, indexation. Si un contrôle échoue, la chaîne s'arrête. |
| `anomaly_detector` | Déclenché à la fin de l'ETL. Scores aberrants, engagement incohérent, avis suspects, incohérences internes. |

## Ce que l'audit a trouvé

![75 470 valeurs manquantes déguisées](docs/img/anidata-nan-deguises.png)

Le jeu brut ne contient presque pas de « vrais » NaN : les trous sont déguisés en texte. Le nettoyage les convertit, normalise les types, découpe les colonnes multi-valuées et marque les valeurs aberrantes sans les supprimer.

## Ce que le jeu nettoyé permet de lire

![Score moyen par décennie](docs/img/anidata-scores.png)

Les variables dérivées (`decade`, `studio_tier`, `drop_ratio`, `weighted_score`, `duration_minutes`…) servent directement l'analyse et les tableaux de bord.

## Ce que la détection d'anomalies signale

![8 831 anomalies](docs/img/anidata-anomalies.png)

Les huit graphiques de l'audit initial sont dans [`docs/img/audit/`](docs/img/audit/).

## Lancer le projet

### Le pipeline de données seul (Python, 10 secondes)

```bash
cd anidata-lab
pip install -r requirements.txt
python airflow/scripts/03_nettoyage.py
python airflow/scripts/04_feature_engineering.py
python airflow/scripts/05_validation.py      # écrit output/rapport_validation.txt
python notebooks/graphiques_readme.py         # régénère les graphiques ci-dessus
```

Les scripts utilisent le dossier du projet en local, et `/opt/airflow` dans le conteneur.

### L'environnement complet (Docker)

```bash
cd anidata-lab
docker compose up -d        # ou ./start.sh, ou start.bat
```

| Service | Adresse |
|---|---|
| Airflow | http://localhost:8080 |
| Grafana | http://localhost:3000 |
| Elasticsearch | http://localhost:9200 |

Prévoir 8 Go de RAM. Les identifiants sont dans `anidata-lab/.env` : ce sont des mots de passe de laboratoire local.

### Les données

`anime.csv`, `anime_with_synopsis.csv` et deux échantillons JSON/XML sont versionnés dans `anidata-lab/data/raw/`. Le fichier des notes (`rating_complete.csv`, environ 700 Mo) ne l'est pas : il vient de [Anime Recommendation Database 2020](https://www.kaggle.com/datasets/hernan4444/anime-recommendation-database-2020) et ne sert qu'à l'audit initial.

## Stack

Airflow · pandas / numpy · Elasticsearch · Logstash · Grafana · PostgreSQL (métadonnées Airflow) · Docker Compose

## Structure

```
anidata-lab/
  airflow/dags/       les trois DAG
  airflow/scripts/    les étapes, lançables seules
  notebooks/          exploration pas à pas, et les graphiques du README
  data/raw/           les sources
  output/             rapports de validation et d'anomalies
  grafana/            tableaux de bord provisionnés
  elk/logstash/       pipeline Logstash
anidata-scraper/      scraper testé (exercice de collecte)
mock-site/            site factice qui sert de cible au scraper
docs/img/             graphiques
```

## Ce que j'en retiens

Chaque brique fonctionne seule ; la difficulté est de les faire tourner ensemble. Le branchement conditionnel, le passage de valeurs entre DAG par XCom et les contrôles bloquants en fin de chaîne sont les trois choses que ce projet m'a vraiment apprises.
