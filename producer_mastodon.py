import argparse
from kafka import KafkaProducer
import json
import re
import time
from datetime import datetime, timezone
from html import unescape
from urllib.error import HTTPError, URLError
from urllib.request import urlopen

from urllib.parse import quote

options = argparse.ArgumentParser()
options.add_argument("--tag", default="tech")
options.add_argument("--interval", type=int, default=20)

mode = options.add_mutually_exclusive_group()
mode.add_argument("--send", action="store_true")
mode.add_argument("--dry-run", action="store_true")
args = options.parse_args()

tag = args.tag.strip().lstrip("#")
if not tag:
    options.error("--tag doit contenir un hashtag")
if args.interval < 1:
    options.error("--interval doit être supérieur à zéro")

url = f"https://mastodon.social/api/v1/timelines/tag/{quote(tag, safe='')}"
dernier_id = None
total = 0
ids_vus = set()
doublons = 0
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
            print(f"Connexion interrompue : {erreur}. Nouvel essai dans {args.interval} secondes.")
            time.sleep(args.interval)
            continue

        nouveaux = 0
        for post in reversed(posts):
            texte = re.sub(r"</p>|<br\s*/?>", " ", post["content"], flags=re.I)
            texte = re.sub(r"<[^>]+>", "", texte)
            texte = " ".join(unescape(texte).split())

            dernier_id = str(post["id"])
            if not texte:
                continue
            if dernier_id in ids_vus:
                doublons += 1
                continue

            message = {
                "id": dernier_id,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "user": post["account"]["acct"],
                "text": texte,
                "label": None,
                "source": "mastodon",
            }

            if producteur is None:
                print(json.dumps(message, indent=2, ensure_ascii=False))
            else:
                contenu = json.dumps(message, ensure_ascii=False).encode("utf-8")
                producteur.send("tweets-raw", contenu).get(timeout=15)
                print(f"Kafka a confirmé le post {message['id']}")
            ids_vus.add(dernier_id)
            nouveaux += 1
            total += 1

        print(f"Posts affichés à ce passage : {nouveaux} | Total : {total}")
        time.sleep(args.interval)

except KeyboardInterrupt:
    print(f"\nCollecte arrêtée. Total de posts affichés : {total}")
    print(f"Doublons ignorés : {doublons}")

finally:
    if producteur is not None:
        producteur.close()





