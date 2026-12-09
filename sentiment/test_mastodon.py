import json
import os

os.makedirs("data_test", exist_ok=True)

tweet = {
    "id": "m1",
    "timestamp": "2026-12-09T10:05:00",
    "user": "x",
    "text": "I love this new release, great work!",
    "label": None,
}

with open("data_test/mastodon_test.json", "w", encoding="utf-8") as f:
    f.write(json.dumps(tweet) + "\n")

print("fichier ecrit")