# Rapport de Projet – Pipeline de Données Football

**UE Indexation et Visualisation de Données Massives – Master 2**

---

## Table des matières

1. [Introduction](#1-introduction)
2. [Architecture générale](#2-architecture-générale)
3. [Partie 1 – Collecte des données via l'API-Football](#3-partie-1--collecte-des-données-via-lapi-football)
4. [Partie 2 – Transmission avec Kafka](#4-partie-2--transmission-avec-kafka)
5. [Partie 3 – Transformation et indexation (Logstash / Elasticsearch)](#5-partie-3--transformation-et-indexation-logstash--elasticsearch)
6. [Partie 4 – Requêtes Elasticsearch](#6-partie-4--requêtes-elasticsearch)
7. [Partie 5 – Visualisation avec Kibana](#7-partie-5--visualisation-avec-kibana)
8. [Partie 6 – Traitement distribué avec Spark](#8-partie-6--traitement-distribué-avec-spark)
9. [Conclusion](#9-conclusion)

---

## 1. Introduction

Ce projet met en œuvre un pipeline de données complet pour la collecte, le
transport, la transformation, l'indexation, la visualisation et l'analyse de
données de matchs de football. Les données proviennent de l'**API-Football v3**
(api-football.com) et sont traitées par une chaîne de composants :

```
API-Football → Producteur Python → Kafka → Logstash → Elasticsearch → Kibana
                                                           ↓
                                                     Spark (analyse)
```

Les 5 championnats européens majeurs (saison 2023-2024) sont collectés :
Premier League, La Liga, Serie A, Bundesliga et Ligue 1, soit environ
**1 900 matchs**.

### Choix techniques

| Composant      | Technologie                     | Justification                                                   |
|----------------|---------------------------------|-----------------------------------------------------------------|
| API            | API-Football v3                 | Riche en données structurées (fixtures, buts, stades, arbitres) |
| Message Broker | Apache Kafka (Confluent 7.6)    | Tolérance aux pannes, découplage producteur/consommateur        |
| ETL            | Logstash 8.12                   | Intégration native Kafka ↔ Elasticsearch                        |
| Indexation     | Elasticsearch 8.12              | Full-text, agrégations, N-gram, fuzzy, time series              |
| Visualisation  | Kibana 8.12                     | Dashboards natifs pour Elasticsearch                            |
| Analyse        | PySpark (local mode)            | Calculs distribués, SQL-like, connecteur ES natif               |
| Orchestration  | Docker Compose                  | Déploiement reproductible en une commande                       |

---

## 2. Architecture générale

```
┌────────────────────────────────────────────────────────────────────┐
│                        docker-compose.yml                         │
│                                                                   │
│  ┌──────────┐   ┌───────┐   ┌──────────┐   ┌───────────────────┐ │
│  │Zookeeper │◄──│ Kafka │◄──│ Logstash │──►│  Elasticsearch    │ │
│  │  :2181   │   │ :9092 │   │  :9600   │   │    :9200          │ │
│  └──────────┘   └───┬───┘   └──────────┘   └────────┬──────────┘ │
│                     │                                │            │
│                     │                          ┌─────┴─────┐      │
│                     │                          │  Kibana   │      │
│                     │                          │  :5601    │      │
│                     │                          └───────────┘      │
└─────────────────────┼────────────────────────────────┼────────────┘
                      │ (port 9092)                    │ (port 9200)
               ┌──────┴──────┐                  ┌──────┴──────┐
               │  Producteur │                  │   PySpark   │
               │   Python    │                  │  (local[*]) │
               └─────────────┘                  └─────────────┘
                   (hôte)                           (hôte)
```

### Réseau Docker

Tous les services partagent le réseau `football_net`. Kafka expose deux
listeners :
- **INTERNAL** (`kafka:29092`) : utilisé par Logstash dans le réseau Docker.
- **EXTERNAL** (`localhost:9092`) : utilisé par le producteur Python sur l'hôte.

---

## 3. Partie 1 – Collecte des données via l'API-Football

### 3.1 API choisie

**API-Football v3** (https://www.api-football.com/documentation-v3)

Endpoint utilisé : `GET /fixtures?league={id}&season={year}`

Chaque fixture retournée contient :
- `fixture` : id, date, arbitre, stade, statut
- `league` : nom, pays, saison, journée
- `teams` : équipe domicile et extérieure
- `goals` : score final
- `score` : mi-temps, prolongations, tirs au but

### 3.2 Producteur Python

**Fichiers** : `producer/config.py`, `producer/fetch_and_produce.py`

Le script itère sur les 5 ligues configurées, appelle l'API pour chaque
ligue et envoie chaque fixture en JSON sur le topic Kafka `football_matches`.

```python
# Extrait simplifié
for league_id, league_name in LEAGUES.items():
    fixtures = fetch_fixtures(league_id, SEASON)
    for fixture in fixtures:
        producer.send(KAFKA_TOPIC, fixture)
    producer.flush()
    time.sleep(7)   # respect du rate-limit
```

Le rate-limit du tier gratuit (10 requêtes/minute) est respecté grâce à un
`time.sleep(7)` entre chaque appel.

### 3.3 Exemple de données extraites

```json
{
  "fixture": {
    "id": 1035037,
    "date": "2023-08-11T19:00:00+00:00",
    "venue": { "name": "Turf Moor", "city": "Burnley" },
    "status": { "short": "FT", "elapsed": 90 }
  },
  "league": {
    "name": "Premier League",
    "country": "England",
    "season": 2023,
    "round": "Regular Season - 1"
  },
  "teams": {
    "home": { "name": "Burnley" },
    "away": { "name": "Manchester City" }
  },
  "goals": { "home": 0, "away": 3 }
}
```

---

## 4. Partie 2 – Transmission avec Kafka

### 4.1 Configuration

Le topic `football_matches` est créé via le script `kafka/topics.sh` :

```bash
docker exec kafka kafka-topics --create \
  --topic football_matches \
  --bootstrap-server localhost:9092 \
  --partitions 3 --replication-factor 1
```

3 partitions permettent un parallélisme de consommation (même si, pour ce
projet, un seul consommateur Logstash est utilisé).

### 4.2 Producteur

Le producteur Python utilise la bibliothèque `kafka-python` :
- Sérialiseur : `json.dumps().encode("utf-8")`
- `acks="all"` : confirmation d'écriture par le broker
- `retries=3` : tentatives en cas d'erreur transitoire

### 4.3 Consommateur

Logstash joue le rôle de consommateur Kafka via son plugin `input { kafka }`.
Configuration : `auto_offset_reset => "earliest"` pour lire tous les messages
depuis le début du topic.

### 4.4 Vérification

```bash
# Lister les topics
docker exec kafka kafka-topics --list --bootstrap-server localhost:9092

# Consommer les messages (vérification manuelle)
docker exec kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic football_matches --from-beginning --max-messages 5
```

---

## 5. Partie 3 – Transformation et indexation (Logstash / Elasticsearch)

### 5.1 Pipeline Logstash

**Fichier** : `logstash/pipeline/kafka_to_es.conf`

Le pipeline comporte 3 étapes :

| Étape   | Description                                                        |
|---------|--------------------------------------------------------------------|
| Input   | Lecture depuis Kafka (`kafka:29092`, topic `football_matches`)     |
| Filter  | Aplatissement du JSON, conversion de types, calcul de métriques    |
| Output  | Indexation dans ES (`football-matches-YYYY.MM`)                    |

#### Filtre détaillé

1. **`date`** : conversion de `fixture.date` (ISO 8601) en `@timestamp`.
2. **`mutate add_field`** : extraction des champs imbriqués vers des champs
   plats (`home_team`, `away_team`, `venue_name`, etc.).
3. **`mutate convert`** : typage des champs numériques en `integer`.
4. **`ruby`** : calcul du `total_goals`, du `result` (home_win / away_win / draw)
   et du score de mi-temps, avec gestion des valeurs `null`.
5. **`mutate add_field`** : construction du champ `message` (concaténation
   lisible du match pour les requêtes texte et N-gram).
6. **`mutate remove_field`** : suppression des objets imbriqués d'origine.

### 5.2 Index Template Elasticsearch

**Fichier** : `logstash/templates/index-template.json`

Le template est poussé par Logstash au démarrage (`manage_template => true`).

#### Analyzers définis

| Analyzer               | Tokenizer        | Filtres              | Usage                           |
|------------------------|------------------|----------------------|---------------------------------|
| `text_analyzer`        | standard         | lowercase, asciifolding | Recherche full-text          |
| `ngram_analyzer`       | ngram (2→4)      | lowercase            | Recherche partielle (N-gram)    |
| `autocomplete_analyzer`| edge_ngram (2→15)| lowercase            | Auto-complétion                 |

#### Mapping des champs principaux

| Champ           | Type    | Sous-champs                          |
|-----------------|---------|--------------------------------------|
| `home_team`     | text    | `.keyword`, `.ngram`, `.autocomplete`|
| `away_team`     | text    | `.keyword`, `.ngram`, `.autocomplete`|
| `league_name`   | text    | `.keyword`, `.ngram`                 |
| `venue_name`    | text    | `.keyword`, `.ngram`, `.autocomplete`|
| `message`       | text    | `.keyword`, `.ngram`, `.autocomplete`|
| `total_goals`   | integer | —                                    |
| `result`        | keyword | —                                    |
| `@timestamp`    | date    | —                                    |

---

## 6. Partie 4 – Requêtes Elasticsearch

Les 5 requêtes sont dans le dossier `elasticsearch/queries/`.

### 6.1 Requête textuelle (`01_text_query.json`)

```json
POST /football-matches-*/_search
{
  "query": {
    "multi_match": {
      "query": "Manchester United",
      "fields": ["home_team", "away_team", "message"],
      "type": "best_fields"
    }
  },
  "sort": [{ "@timestamp": "desc" }],
  "size": 50
}
```

**Objectif** : retrouver tous les matchs impliquant Manchester United en
utilisant l'analyseur `text_analyzer` (tokenisation + lowercase + asciifolding).

### 6.2 Agrégation (`02_aggregation.json`)

```json
POST /football-matches-*/_search
{
  "size": 0,
  "query": { "term": { "match_status": "FT" } },
  "aggs": {
    "par_ligue": {
      "terms": { "field": "league_name.keyword", "size": 10 },
      "aggs": {
        "buts_moyens": { "avg": { "field": "total_goals" } },
        "total_buts_ligue": { "sum": { "field": "total_goals" } },
        "par_resultat": { "terms": { "field": "result", "size": 3 } }
      }
    }
  }
}
```

**Objectif** : statistiques globales par ligue (buts moyens, total,
répartition victoire domicile / extérieur / nul) et top 10 des équipes à
domicile.

### 6.3 Requête N-gram (`03_ngram.json`)

```json
POST /football-matches-*/_search
{
  "query": {
    "multi_match": {
      "query": "ars",
      "fields": ["home_team.ngram", "away_team.ngram", "venue_name.ngram"]
    }
  },
  "highlight": { "fields": { "home_team.ngram": {}, "away_team.ngram": {} } }
}
```

**Objectif** : recherche partielle — taper « ars » retrouve *Arsenal*,
*Marseille*, etc. Le `ngram_tokenizer` (min_gram=2, max_gram=4) a indexé tous
les bi/tri/quadrigrammes.

### 6.4 Requête floue (`04_fuzzy.json`)

```json
POST /football-matches-*/_search
{
  "query": {
    "multi_match": {
      "query": "Liverpol",
      "fields": ["home_team", "away_team"],
      "fuzziness": "AUTO",
      "prefix_length": 1
    }
  }
}
```

**Objectif** : tolérance aux fautes de frappe. « Liverpol » (manque un *o*)
retrouve les matchs de *Liverpool* grâce à la distance de Levenshtein
(fuzziness AUTO = 2 pour les termes ≥ 6 caractères).

### 6.5 Série temporelle (`05_timeseries.json`)

```json
POST /football-matches-*/_search
{
  "size": 0,
  "query": {
    "bool": {
      "filter": [
        { "term": { "match_status": "FT" } },
        { "range": { "@timestamp": { "gte": "2023-08-01", "lte": "2024-06-30" } } }
      ]
    }
  },
  "aggs": {
    "matchs_par_semaine": {
      "date_histogram": { "field": "@timestamp", "calendar_interval": "week" },
      "aggs": {
        "nombre_matchs": { "value_count": { "field": "fixture_id" } },
        "buts_moyens": { "avg": { "field": "total_goals" } }
      }
    }
  }
}
```

**Objectif** : évolution hebdomadaire du nombre de matchs et de la moyenne de
buts sur la saison 2023-2024. Permet d'identifier les pics d'activité
(journées européennes, trêves, etc.).

---

## 7. Partie 5 – Visualisation avec Kibana

Accès : **http://localhost:5601**

### 7.1 Data View

Un Data View `football-matches-*` est créé avec le champ temporel `@timestamp`.

### 7.2 Visualisations créées

| # | Type           | Description                              |
|---|----------------|------------------------------------------|
| A | Bar chart      | Nombre de matchs par ligue               |
| B | Line chart     | Nombre de matchs par semaine             |
| C | Pie chart      | Répartition home_win / away_win / draw   |
| D | Metric         | Moyenne de buts par match                |
| E | Horizontal bar | Top 10 équipes – buts à domicile         |
| F | Heatmap        | Buts moyens par ligue et par mois        |

Les 6 visualisations sont regroupées dans un dashboard **Football Analytics**.

*(Captures d'écran à ajouter dans `report/screenshots/`)*

---

## 8. Partie 6 – Traitement distribué avec Spark

### 8.1 Choix : Spark (PySpark)

Nous avons choisi **Apache Spark** plutôt que Hadoop car :

- Spark opère en mémoire (plus rapide pour les agrégations itératives).
- L'API DataFrame / SQL est très lisible.
- Le connecteur `elasticsearch-spark` permet de lire directement les index ES
  sans ETL intermédiaire.
- Le mode `local[*]` permet de travailler sans cluster dédié, ce qui est
  pratique pour un projet pédagogique.

### 8.2 Job PySpark

**Fichier** : `spark/job_read_es_compute.py`

Le job effectue 3 calculs distribués :

#### A. Statistiques par ligue

Agrégation par `league_name` : nombre de matchs, buts moyens, min, max et
total de buts.

```
+----------------+---------+--------+--------+--------+----------+
|league_name     |nb_matchs|moy_buts|max_buts|min_buts|total_buts|
+----------------+---------+--------+--------+--------+----------+
|Bundesliga      |      306|    3.19|       9|       0|       976|
|Premier League  |      380|    2.85|       9|       0|      1084|
|...             |         |        |        |        |          |
+----------------+---------+--------+--------+--------+----------+
```

#### B. Classement des équipes

Calcul des points (V=3, N=1, D=0), buts pour/contre et différence de buts,
à domicile et à l'extérieur combinés, trié par ligue puis par points.

#### C. Statistiques par stade

Nombre de matchs et moyenne de buts par stade, permettant d'identifier les
stades les plus « prolifiques ».

### 8.3 Export des résultats

Les résultats sont exportés dans `spark/output/` en JSON et CSV :
- `stats_par_ligue/`
- `classement_equipes/`
- `classement_equipes_csv/`
- `stats_par_stade/`

### 8.4 Exécution

```bash
cd spark
pip install pyspark
python job_read_es_compute.py
```

---

## 9. Conclusion

Ce projet démontre la mise en place d'un pipeline de données de bout en bout :

1. **Collecte** : extraction automatisée depuis une API REST (API-Football v3).
2. **Transport** : transmission fiable via Apache Kafka.
3. **Transformation** : ETL avec Logstash (aplatissement, enrichissement).
4. **Indexation** : mapping Elasticsearch avec analyzers (text, N-gram, edge N-gram).
5. **Requêtes** : 5 types de requêtes ES (full-text, agrégation, N-gram, fuzzy, time series).
6. **Visualisation** : dashboards Kibana interactifs.
7. **Analyse** : calculs distribués avec PySpark (statistiques, classement, analyse par stade).

L'ensemble est orchestré via Docker Compose et peut être déployé en une
commande (`docker-compose up -d`).

### Difficultés rencontrées

- **Double listener Kafka** : la communication entre conteneurs Docker et
  l'hôte nécessite deux listeners (INTERNAL / EXTERNAL) avec des adresses
  différentes.
- **Gestion des `null`** dans les buts (matchs non terminés) : géré via un
  filtre Ruby dans Logstash.
- **Rate-limiting API** : le tier gratuit impose un délai entre les requêtes.

### Améliorations possibles

- Ajout d'un ingestion en temps réel (live scores).
- Enrichissement des données (statistiques détaillées par joueur).
- Déploiement Spark en mode cluster pour le traitement à grande échelle.
