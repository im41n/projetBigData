import json
import sys
import time

from kafka import KafkaProducer

tag = sys.argv[1] if len(sys.argv) > 1 else "#spiketest"
n = int(sys.argv[2]) if len(sys.argv) > 2 else 60
tag = tag.lower()  # Spark extrait les hashtags en minuscules

producteur = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

debut = time.strftime("%H:%M:%S")
print("début pic", debut)

for i in range(n):
    producteur.send("tweets-raw", {
        "id": f"spike-{time.time_ns()}-{i}",
        "timestamp": debut,
        "user": "spike",
        "text": f"test {tag} numéro {i}",
        "label": None,
    })

producteur.flush()
print(f"{n} messages envoyés avec le hashtag {tag}")