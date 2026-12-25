import argparse
import csv
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaProducer

options = argparse.ArgumentParser()
options.add_argument("--file", default=Path(__file__).with_name("sentiment140_10000.csv"))
options.add_argument("--limit", type=int, default=1)
options.add_argument("--rate", type=int, default=1)
options.add_argument("--send", action="store_true")
args = options.parse_args()

if args.limit < 1 or args.rate < 1:
    options.error("--limit et --rate doivent être supérieurs à zéro")

producteur = None
compteur = 0

try:
    if args.send:
        producteur = KafkaProducer(bootstrap_servers="localhost:9092")

    with open(args.file, encoding="latin-1", newline="") as fichier:
        for tweet in csv.reader(fichier):
            if len(tweet) != 6 or not tweet[1].strip() or not tweet[5].strip():
                continue

            debut = time.monotonic()
            message = {
                "id": tweet[1],
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "user": tweet[4],
                "text": tweet[5],
                "label": int(tweet[0]),
            }

            if producteur is not None:
                contenu = json.dumps(message).encode("utf-8")
                producteur.send("tweets-raw", value=contenu).get(timeout=15)

            compteur += 1
            if compteur <= 3 or compteur % 100 == 0:
                print(f"Tweet {compteur} | ID {message['id']} | {message['timestamp']}")

            if compteur == args.limit:
                break

            temps_restant = 1 / args.rate - (time.monotonic() - debut)
            time.sleep(max(0, temps_restant))
finally:
    if producteur is not None:
        producteur.close()

if args.send:
    print(f"Tweets confirmés par Kafka : {compteur}")
else:
    print(f"Tweets lus localement : {compteur}")

