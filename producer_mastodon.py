import argparse
import json
import re
import time
from datetime import datetime, timezone
from html import unescape
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import urlopen

from kafka import KafkaProducer

options = argparse.ArgumentParser()
options.add_argument("--tag", default="tech")
options.add_argument("--interval", type=int, default=20)
options.add_argument(
    "--instance",
    default="mastodon.social,fosstodon.org",
    help="une ou plusieurs instances separees par des virgules, dans l'ordre d'essai",
)

mode = options.add_mutually_exclusive_group()
mode.add_argument("--send", action="store_true")
mode.add_argument("--dry-run", action="store_true")
args = options.parse_args()

tag = args.tag.strip().lstrip("#")
if not tag:
    options.error("--tag doit contenir un hashtag")
if args.interval < 1:
    options.error("--interval doit être supérieur à zéro")

instances = [i.strip() for i in args.instance.split(",") if i.strip()]
if not instances:
    options.error("--instance doit contenir au moins une instance")

index = 0
dernier_id = None
total = 0
ids_vus = set()
doublons = 0
refus_consecutifs = 0
producteur = None

try:
    if args.send:
        producteur = KafkaProducer(bootstrap_servers="localhost:9092")

    while True:
        instance = instances[index]
        url = f"https://{instance}/api/v1/timelines/tag/{quote(tag, safe='')}"
        if dernier_id is None:
            adresse = f"{url}?limit=1"
        else:
            adresse = f"{url}?min_id={dernier_id}&limit=40"

        try:
            with urlopen(adresse, timeout=15) as reponse:
                posts = json.load(reponse)
            refus_consecutifs = 0
        except HTTPError as erreur:
            if erreur.code in (401, 422):
                # Instance qui refuse la requete : on passe a la suivante.
                refus_consecutifs += 1
                if refus_consecutifs >= len(instances):
                    print(f"HTTP {erreur.code} sur toutes les instances. Collecte arrêtée.")
                    break
                index = (index + 1) % len(instances)
                # Les identifiants sont propres a chaque instance : on repart du dernier post.
                dernier_id = None
                print(f"HTTP {erreur.code} sur {instance}. Changement d'instance : {instances[index]}")
                continue
            if erreur.code == 429:
                # Trop de requetes : on attend puis on reessaie la meme instance.
                try:
                    attente = int(erreur.headers.get("Retry-After", ""))
                except (TypeError, ValueError):
                    attente = 60
                attente = min(max(attente, args.interval), 300)
                print(f"HTTP 429 sur {instance}. Trop de requêtes, nouvel essai dans {attente} secondes.")
                time.sleep(attente)
                continue
            if erreur.code >= 500:
                print(f"HTTP {erreur.code} sur {instance}. Nouvel essai dans {args.interval} secondes.")
                time.sleep(args.interval)
                continue
            print(f"HTTP {erreur.code} sur {instance}. Collecte arrêtée.")
            break
        except (URLError, OSError) as erreur:
            print(f"Connexion interrompue : {erreur}. Nouvel essai dans {args.interval} secondes.")
            time.sleep(args.interval)
            continue

        nouveaux = 0
        for post in reversed(posts):
            dernier_id = str(post["id"])

            texte = re.sub(r"</p>|<br\s*/?>", " ", post["content"], flags=re.I)
            texte = re.sub(r"<[^>]+>", "", texte)
            texte = " ".join(unescape(texte).split())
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
    print(f"\nTotal de posts affichés : {total}")
    print(f"Doublons ignorés : {doublons}")
finally:
    if producteur is not None:
        producteur.close()