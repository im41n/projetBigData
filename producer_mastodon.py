import argparse
import csv
import json
import re
import time
from datetime import datetime, timezone
from html import unescape
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import urlopen

from kafka import KafkaProducer

options = argparse.ArgumentParser()
options.add_argument("--tag", default="tech")
options.add_argument(
    "--trending",
    action="store_true",
    help="suivre le hashtag en tendance du moment au lieu de --tag "
    "(--tag sert de repli si les tendances sont indisponibles)",
)
options.add_argument("--interval", type=int, default=20)
options.add_argument(
    "--instance",
    default="mastodon.social,fosstodon.org",
    help="une ou plusieurs instances separees par des virgules, dans l'ordre d'essai",
)
options.add_argument(
    "--state-file",
    default=None,
    help="fichier ou garder les identifiants deja traites (par defaut en mode --send : "
    "mastodon_ids_vus.txt a cote du script)",
)
options.add_argument(
    "--reset-state",
    action="store_true",
    help="efface le fichier d'identifiants avant de demarrer",
)
options.add_argument(
    "--fallback-file",
    default=None,
    help="CSV Sentiment140 a rejouer si Mastodon devient indisponible "
    "(sans cette option, le script continue d'essayer Mastodon)",
)
options.add_argument(
    "--fallback-rate",
    type=int,
    default=10,
    help="tweets par seconde pendant le rejeu de secours (defaut 10)",
)
options.add_argument(
    "--fallback-limit",
    type=int,
    default=0,
    help="nombre maximal de tweets rejoues en secours (0 = tout le fichier)",
)
options.add_argument(
    "--max-failures",
    type=int,
    default=5,
    help="echecs consecutifs (connexion, 429, erreur serveur) avant la bascule (defaut 5)",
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

if args.fallback_rate < 1 or args.max_failures < 1 or args.fallback_limit < 0:
    options.error("--fallback-rate et --max-failures doivent être supérieurs à zéro, --fallback-limit ne peut pas être négatif")
if args.fallback_file and not Path(args.fallback_file).is_file():
    # On verifie des le depart : il serait trop tard de decouvrir l'erreur pendant la panne.
    options.error(f"--fallback-file introuvable : {args.fallback_file}")

if args.state_file:
    chemin_etat = Path(args.state_file)
elif args.send:
    chemin_etat = Path(__file__).with_name("mastodon_ids_vus.txt")
else:
    chemin_etat = None

if args.reset_state and chemin_etat is None:
    options.error("--reset-state demande --send ou --state-file")


def tendance_du_moment(liste_instances):
    """Premier hashtag de l'endpoint des tendances, sur la premiere instance qui repond."""
    for numero, nom_instance in enumerate(liste_instances):
        adresse_tendances = f"https://{nom_instance}/api/v1/trends/tags?limit=10"
        try:
            with urlopen(adresse_tendances, timeout=15) as reponse:
                tendances = json.load(reponse)
        except (HTTPError, URLError, OSError, ValueError) as erreur:
            print(f"Tendances indisponibles sur {nom_instance} : {erreur}")
            continue
        if not isinstance(tendances, list):
            continue
        for element in tendances:
            nom = str(element.get("name", "")).strip().lstrip("#") if isinstance(element, dict) else ""
            if nom:
                historique = element.get("history") or []
                usages = historique[0].get("uses") if historique and isinstance(historique[0], dict) else "?"
                print(f"Tendance retenue sur {nom_instance} : #{nom} ({usages} utilisations aujourd'hui)")
                return numero, nom
    return None, None


index = 0
if args.trending:
    numero_tendance, tag_tendance = tendance_du_moment(instances)
    if tag_tendance:
        index = numero_tendance
        tag = tag_tendance
    else:
        print(f"Aucune tendance disponible. Repli sur le hashtag #{tag}.")
print(f"Hashtag suivi : #{tag}")

dernier_id = None
total = 0
ids_vus = set()
doublons = 0
refus_consecutifs = 0
echecs = 0
raison_arret = None
bascule = False
total_replay = 0
doublons_replay = 0
ids_replay = set()
producteur = None
fichier_ids = None


def seuil_atteint():
    """Vrai si un rejeu de secours est prevu et que Mastodon a trop echoue d'affilee."""
    return bool(args.fallback_file) and echecs >= args.max_failures


try:
    if chemin_etat is not None:
        # Memoire des identifiants entre deux lancements : un post deja envoye
        # n'est pas renvoye a Kafka apres un redemarrage.
        if args.reset_state and chemin_etat.exists():
            chemin_etat.unlink()
        if chemin_etat.exists():
            lignes = chemin_etat.read_text(encoding="utf-8").splitlines()
            ids_vus.update(ligne.strip() for ligne in lignes if ligne.strip())
        print(f"IDs déjà connus rechargés : {len(ids_vus)} ({chemin_etat})")
        fichier_ids = chemin_etat.open("a", encoding="utf-8")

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
            echecs = 0
        except HTTPError as erreur:
            if erreur.code in (401, 422):
                # Instance qui refuse la requete : on passe a la suivante.
                refus_consecutifs += 1
                if refus_consecutifs >= len(instances):
                    raison_arret = f"HTTP {erreur.code} sur toutes les instances"
                    print(f"{raison_arret}. Collecte arrêtée.")
                    break
                index = (index + 1) % len(instances)
                # Les identifiants sont propres a chaque instance : on repart du dernier post.
                dernier_id = None
                print(f"HTTP {erreur.code} sur {instance}. Changement d'instance : {instances[index]}")
                continue
            if erreur.code == 429:
                # Trop de requetes : on attend puis on reessaie la meme instance.
                echecs += 1
                if seuil_atteint():
                    raison_arret = f"{echecs} refus 429 consécutifs"
                    print(f"{raison_arret}. Collecte arrêtée.")
                    break
                try:
                    attente = int(erreur.headers.get("Retry-After", ""))
                except (TypeError, ValueError):
                    attente = 60
                attente = min(max(attente, args.interval), 300)
                print(f"HTTP 429 sur {instance}. Trop de requêtes, nouvel essai dans {attente} secondes.")
                time.sleep(attente)
                continue
            if erreur.code >= 500:
                echecs += 1
                if seuil_atteint():
                    raison_arret = f"{echecs} erreurs serveur consécutives (dernière : HTTP {erreur.code})"
                    print(f"{raison_arret}. Collecte arrêtée.")
                    break
                print(f"HTTP {erreur.code} sur {instance}. Nouvel essai dans {args.interval} secondes.")
                time.sleep(args.interval)
                continue
            raison_arret = f"HTTP {erreur.code} sur {instance}"
            print(f"{raison_arret}. Collecte arrêtée.")
            break
        except (URLError, OSError) as erreur:
            echecs += 1
            if seuil_atteint():
                raison_arret = f"{echecs} échecs de connexion consécutifs"
                print(f"{raison_arret}. Collecte arrêtée.")
                break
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
            if fichier_ids is not None:
                fichier_ids.write(dernier_id + "\n")
                fichier_ids.flush()
            nouveaux += 1
            total += 1

        print(f"Posts affichés à ce passage : {nouveaux} | Total : {total}")
        time.sleep(args.interval)

    if raison_arret and args.fallback_file:
        # Mastodon ne repond plus : on poursuit la demonstration avec le rejeu du CSV.
        bascule = True
        print(f"Mastodon indisponible ({raison_arret}).")
        print(f"Bascule sur le rejeu de {args.fallback_file} à {args.fallback_rate} tweets par seconde.")
        debut_rejeu = time.monotonic()
        with open(args.fallback_file, encoding="latin-1", newline="") as fichier:
            for tweet in csv.reader(fichier):
                # Meme filtre que producer_replay.py : 6 colonnes, id et texte non vides
                if len(tweet) != 6 or not tweet[1].strip() or not tweet[5].strip():
                    continue
                if tweet[1] in ids_replay:
                    doublons_replay += 1
                    continue
                ids_replay.add(tweet[1])

                message = {
                    "id": tweet[1],
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "user": tweet[4],
                    "text": tweet[5],
                    "label": int(tweet[0]) if tweet[0].strip().isdigit() else None,
                    "source": "replay",
                }

                if producteur is not None:
                    contenu = json.dumps(message, ensure_ascii=False).encode("utf-8")
                    producteur.send("tweets-raw", contenu).get(timeout=15)
                total_replay += 1

                if total_replay <= 3 or total_replay % 100 == 0:
                    verbe = "confirmés par Kafka" if producteur is not None else "lus localement"
                    print(f"Rejeu de secours : {total_replay} tweets {verbe} (dernier ID {message['id']})")

                if args.fallback_limit and total_replay >= args.fallback_limit:
                    break

                attente = debut_rejeu + total_replay / args.fallback_rate - time.monotonic()
                if attente > 0:
                    time.sleep(attente)

        print(f"Rejeu de secours terminé : {total_replay} tweets, {doublons_replay} doublons ignorés.")
        print(f"Total de posts Mastodon avant la bascule : {total}")
except KeyboardInterrupt:
    print(f"\nTotal de posts affichés : {total}")
    print(f"Doublons ignorés : {doublons}")
    if bascule:
        print(f"Rejeu de secours : {total_replay} tweets, {doublons_replay} doublons ignorés")
finally:
    if fichier_ids is not None:
        fichier_ids.close()
    if producteur is not None:
        producteur.close()