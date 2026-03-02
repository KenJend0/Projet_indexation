"""
Producteur Kafka - collecte les fixtures depuis l'API-Football v3
et les publie en JSON sur le topic football_matches.

Usage :
    cd producer
    pip install -r requirements.txt
    python fetch_and_produce.py
"""

import json
import sys
import time

import requests
from kafka import KafkaProducer

from config import (
    API_KEY,
    API_BASE_URL,
    KAFKA_BOOTSTRAP,
    KAFKA_TOPIC,
    LEAGUES,
    SEASON,
)


def get_producer() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )


def fetch_fixtures(league_id: int, season: int) -> list:
    url     = f"{API_BASE_URL}/fixtures"
    headers = {"x-apisports-key": API_KEY}
    params  = {"league": league_id, "season": season}

    resp = requests.get(url, headers=headers, params=params, timeout=30)
    resp.raise_for_status()

    data = resp.json()

    # Quota restant (header de réponse API)
    remaining = resp.headers.get("x-ratelimit-requests-remaining", "?")
    print(f"  requetes restantes : {remaining}")

    if data.get("errors"):
        print(f"  erreur API : {data['errors']}")
        return []

    return data.get("response", [])


def main():
    if not API_KEY:
        print("Erreur : variable API_FOOTBALL_KEY non definie dans .env")
        sys.exit(1)

    producer   = get_producer()
    total_sent = 0

    for league_id, league_name in LEAGUES.items():
        print(f"\n{league_name} (id={league_id}, saison={SEASON})")

        try:
            fixtures = fetch_fixtures(league_id, SEASON)
        except requests.RequestException as exc:
            print(f"  erreur reseau : {exc}")
            continue

        print(f"  {len(fixtures)} fixtures recuperees")

        for fixture in fixtures:
            producer.send(KAFKA_TOPIC, fixture)
            total_sent += 1

        producer.flush()
        print(f"  {len(fixtures)} messages envoyes sur {KAFKA_TOPIC}")

        # Pause entre les requetes (rate-limit : 10 req/min sur le free tier)
        time.sleep(7)

    print(f"\nTotal : {total_sent} messages publies sur Kafka")
    producer.close()


if __name__ == "__main__":
    main()
