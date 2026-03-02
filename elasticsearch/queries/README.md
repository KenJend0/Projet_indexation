# Requêtes Elasticsearch

Toutes les requêtes ci-dessous s'exécutent sur l'index `football-matches-*`.

## Exécution

Via **Kibana Dev Tools** (`http://localhost:5601` → Management → Dev Tools) :

```
POST /football-matches-*/_search
{ <contenu du fichier JSON> }
```

Ou via **curl** :

```bash
curl -X POST "http://localhost:9200/football-matches-*/_search?pretty" \
  -H "Content-Type: application/json" \
  -d @01_text_query.json
```

---

## 01 – Requête textuelle (`01_text_query.json`)

Recherche full-text sur les noms d'équipes via `multi_match`. Exemple :
trouver tous les matchs impliquant **Manchester United**.

Les champs interrogés sont `home_team`, `away_team` et `message` (champ
concaténé contenant le résumé du match).

---

## 02 – Agrégation (`02_aggregation.json`)

Agrégation multi-niveaux :
- **Par ligue** : nombre de buts moyens, total de buts, répartition des
  résultats (victoire domicile / extérieur / nul).
- **Top équipes à domicile** : les 10 équipes ayant marqué le plus de buts à
  domicile.

`"size": 0` car seuls les buckets d'agrégation nous intéressent.

---

## 03 – Requête N-gram (`03_ngram.json`)

Utilise le sous-champ `.ngram` (indexé avec un `ngram_tokenizer` min=2, max=4)
pour retrouver des matchs à partir d'un fragment de texte.

Exemple : taper **"ars"** retrouve *Arsenal*, *Marseille*, etc.
Le `highlight` montre les tokens correspondants.

---

## 04 – Requête floue / fuzzy (`04_fuzzy.json`)

Recherche avec tolérance aux fautes de frappe grâce à `fuzziness: "AUTO"`.

Exemple : **"Liverpol"** → retrouve les matchs de *Liverpool*.

---

## 05 – Série temporelle (`05_timeseries.json`)

`date_histogram` par semaine sur la saison 2023-2024 :
- Nombre de matchs joués par semaine.
- Moyenne de buts par match par semaine.
- Total de buts par semaine.

Permet de visualiser l'activité du calendrier footballistique.
