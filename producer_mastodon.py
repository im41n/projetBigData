import argparse
from kafka import KafkaProducer
import json
import re
import time
from datetime import datetime, timezone
from html import unescape
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

url = "https://mastodon.social/api/v1/timelines/tag/tech"
dernier_id = None
total = 0
options = argparse.ArgumentParser()
options.add_argument("--send", action="store_true")
args = options.parse_args()

producteur = None
if args.send:
    producteur = KafkaProducer(bootstrap_servers="localhost:9092")
try:
    while True:
        if dernier_id is None:
            adresse = f"{url}?limit=1"
        else:
            adresse = f"{url}?min_id={dernier_id}&limit=40"

        try:
            with urlopen(adresse, timeout=15) as reponse:
                posts = json.load(reponse)
        except HTTPError as erreur:
            print(f"Mastodon a répondu HTTP {erreur.code}. Collecte arrêtée.")
            break
        except (URLError, OSError) as erreur:
            print(f"Connexion interrompue : {erreur}. Nouvel essai dans 20 secondes.")
            time.sleep(20)
            continue

        nouveaux = 0
        for post in reversed(posts):
            texte = re.sub(r"</p>|<br\s*/?>", " ", post["content"], flags=re.I)
            texte = re.sub(r"<[^>]+>", "", texte)
            texte = " ".join(unescape(texte).split())

            dernier_id = str(post["id"])
            if not texte:
                continue

            message = {
                "id": dernier_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "user": post["account"]["acct"],
                "text": texte,
                "label": None,
            }

            if producteur is None:
                print(json.dumps(message, indent=2, ensure_ascii=False))
            else:
                contenu = json.dumps(message, ensure_ascii=False).encode("utf-8")
                producteur.send("tweets-raw", contenu).get(timeout=15)
                print(f"Kafka a confirmé le post {message['id']}")
            nouveaux += 1
            total += 1

        print(f"Posts affichés à ce passage : {nouveaux} | Total : {total}")
        time.sleep(20)

except KeyboardInterrupt:
    print(f"\nCollecte arrêtée. Total de posts affichés : {total}")

finally:
    if producteur is not None:
        producteur.close()
