"""
Configuration du producteur Kafka pour l'API-Football v3.
Les variables sensibles sont lues depuis le fichier .env
"""

import os
from dotenv import load_dotenv

load_dotenv()

# ── API-Football v3 ──────────────────────────────────────────────────
API_KEY      = os.getenv("API_FOOTBALL_KEY", "")
API_BASE_URL = "https://v3.football.api-sports.io"

# ── Kafka ─────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC     = "football_matches"

# ── Ligues à récupérer (id API-Football → nom lisible) ───────────────
LEAGUES = {
    39:  "Premier League",
    140: "La Liga",
    135: "Serie A",
    78:  "Bundesliga",
    61:  "Ligue 1",
}

# Saison à récupérer
SEASON = 2023          # correspond à la saison 2023-2024
