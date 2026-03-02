# Visualisations Kibana

Accéder à Kibana : **http://localhost:5601**

### A. Histogramme – Nombre de matchs par ligue

- Type : **Bar chart (vertical)**
- Axe X : `league_name.keyword` (Terms)
- Axe Y : Count
- Titre : *Nombre de matchs par ligue*

### B. Courbe temporelle – Matchs par semaine

- Type : **Line chart**
- Axe X : `@timestamp` (Date histogram, interval = week)
- Axe Y : Count
- Titre : *Nombre de matchs par semaine (saison 2023-2024)*

### C. Pie chart – Répartition des résultats

- Type : **Pie**
- Slice by : `result` (Terms)
- Taille : Count
- Titre : *Répartition home_win / away_win / draw*

### D. Metric – Moyenne de buts par match

- Type : **Metric**
- Aggregation : Average on `total_goals`
- Titre : *Moyenne de buts par match*

### E. Bar chart – Top 10 équipes (buts marqués à domicile)

- Type : **Bar chart (horizontal)**
- Axe Y : `home_team.keyword` (Terms, size=10, order by sum of home_goals)
- Axe X : Sum of `home_goals`
- Titre : *Top 10 équipes – buts à domicile*


