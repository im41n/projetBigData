
import argparse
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


# --------------------------------------------------
# 1. AUTOMATIC HASHTAG SELECTION
# --------------------------------------------------

def choisir_tag_tendance(instance):
    """Retourne le premier hashtag valide parmi les tendances Mastodon."""

    adresse = f"https://{instance}/api/v1/trends/tags"

    with urlopen(adresse, timeout=15) as reponse:
        tendances = json.load(reponse)

    if not isinstance(tendances, list):
        raise ValueError("Format inattendu pour les tendances Mastodon")

    for tendance in tendances:
        nom = str(tendance.get("name", "")).strip().lstrip("#")

        if nom:
            return nom

    raise ValueError("Aucun hashtag tendance disponible")


# --------------------------------------------------
# 2. ARGUMENTS
# --------------------------------------------------

options = argparse.ArgumentParser()

options.add_argument(
    "--tag",
    default="tech",
    help="Hashtag à suivre ou 'auto' pour choisir une tendance"
)

options.add_argument("--interval", type=int, default=20)

options.add_argument(
    "--instance",
    default="mastodon.social,fosstodon.org",
    help="Une ou plusieurs instances séparées par des virgules"
)

options.add_argument(
    "--state-file",
    default=None,
    help="Fichier contenant les identifiants déjà traités"
)

options.add_argument(
    "--reset-state",
    action="store_true",
    help="Efface le fichier d'identifiants avant de démarrer"
)

mode = options.add_mutually_exclusive_group()
mode.add_argument("--send", action="store_true")
mode.add_argument("--dry-run", action="store_true")

args = options.parse_args()


# --------------------------------------------------
# 3. VALIDATION
# --------------------------------------------------

tag_saisi = args.tag.strip().lstrip("#").lower()

tag_auto = tag_saisi == "auto"
tag = None if tag_auto else tag_saisi

if not tag_auto and not tag:
    options.error("--tag doit contenir un hashtag ou auto")

if args.interval < 1:
    options.error("--interval doit être supérieur à zéro")

instances = [
    i.strip()
    for i in args.instance.split(",")
    if i.strip()
]

if not instances:
    options.error("--instance doit contenir au moins une instance")


# --------------------------------------------------
# 4. FICHIER D'ETAT
# --------------------------------------------------

if args.state_file:
    chemin_etat = Path(args.state_file)

elif args.send:
    chemin_etat = Path(__file__).with_name("mastodon_ids_vus.txt")

else:
    chemin_etat = None


if args.reset_state and chemin_etat is None:
    options.error("--reset-state demande --send ou --state-file")


# --------------------------------------------------
# 5. VARIABLES
# --------------------------------------------------

index = 0
dernier_id = None

total = 0
ids_vus = set()
doublons = 0

refus_consecutifs = 0

producteur = None
fichier_ids = None


# --------------------------------------------------
# 6. EXECUTION
# --------------------------------------------------

try:

    # ----------------------------------------------
    # AUTOMATIC HASHTAG SELECTION
    # ----------------------------------------------

    if tag_auto:

        for candidate in instances:

            try:

                tag = choisir_tag_tendance(candidate)

                index = instances.index(candidate)

                print(
                    f"Hashtag automatique sélectionné : "
                    f"#{tag} sur {candidate}"
                )

                break

            except (HTTPError, URLError, OSError, ValueError) as erreur:

                print(
                    f"Impossible de récupérer les tendances "
                    f"sur {candidate} : {erreur}"
                )

        if tag is None:

            raise SystemExit(
                "Aucun hashtag tendance disponible sur les instances."
            )

    else:

        print(f"Hashtag sélectionné manuellement : #{tag}")


    # ----------------------------------------------
    # LOAD PREVIOUSLY SEEN IDS
    # ----------------------------------------------

    if chemin_etat is not None:

        if args.reset_state and chemin_etat.exists():
            chemin_etat.unlink()

        if chemin_etat.exists():

            lignes = chemin_etat.read_text(
                encoding="utf-8"
            ).splitlines()

            ids_vus.update(
                ligne.strip()
                for ligne in lignes
                if ligne.strip()
            )

        print(
            f"IDs déjà connus rechargés : "
            f"{len(ids_vus)} ({chemin_etat})"
        )

        fichier_ids = chemin_etat.open(
            "a",
            encoding="utf-8"
        )


    # ----------------------------------------------
    # CONNECT TO KAFKA
    # ----------------------------------------------

    if args.send:

        producteur = KafkaProducer(
            bootstrap_servers="localhost:9092"
        )

        print("Connexion Kafka établie.")


    # ----------------------------------------------
    # MAIN COLLECTION LOOP
    # ----------------------------------------------

    while True:

        instance = instances[index]

        url = (
            f"https://{instance}/api/v1/timelines/tag/"
            f"{quote(tag, safe='')}"
        )

        if dernier_id is None:

            adresse = f"{url}?limit=1"

        else:

            adresse = f"{url}?min_id={dernier_id}&limit=40"


        # ------------------------------------------
        # HTTP REQUEST
        # ------------------------------------------

        try:

            with urlopen(adresse, timeout=15) as reponse:

                posts = json.load(reponse)

            refus_consecutifs = 0

        except HTTPError as erreur:

            if erreur.code in (401, 422):

                refus_consecutifs += 1

                if refus_consecutifs >= len(instances):

                    print(
                        f"HTTP {erreur.code} sur toutes les instances. "
                        "Collecte arrêtée."
                    )

                    break

                index = (index + 1) % len(instances)

                dernier_id = None

                print(
                    f"HTTP {erreur.code} sur {instance}. "
                    f"Changement d'instance : {instances[index]}"
                )

                continue


            if erreur.code == 429:

                try:

                    attente = int(
                        erreur.headers.get("Retry-After", "")
                    )

                except (TypeError, ValueError):

                    attente = 60

                attente = min(
                    max(attente, args.interval),
                    300
                )

                print(
                    f"HTTP 429 sur {instance}. "
                    f"Nouvel essai dans {attente} secondes."
                )

                time.sleep(attente)

                continue


            if erreur.code >= 500:

                print(
                    f"HTTP {erreur.code} sur {instance}. "
                    f"Nouvel essai dans {args.interval} secondes."
                )

                time.sleep(args.interval)

                continue


            print(
                f"HTTP {erreur.code} sur {instance}. "
                "Collecte arrêtée."
            )

            break


        except (URLError, OSError) as erreur:

            print(
                f"Connexion interrompue : {erreur}. "
                f"Nouvel essai dans {args.interval} secondes."
            )

            time.sleep(args.interval)

            continue


        # ------------------------------------------
        # PROCESS POSTS
        # ------------------------------------------

        nouveaux = 0

        for post in reversed(posts):

            dernier_id = str(post["id"])

            # HTML cleaning
            texte = re.sub(
                r"</p>|<br\s*/?>",
                " ",
                post["content"],
                flags=re.I
            )

            texte = re.sub(
                r"<[^>]+>",
                "",
                texte
            )

            texte = " ".join(
                unescape(texte).split()
            )


            # Ignore empty messages
            if not texte:
                continue


            # Duplicate protection
            if dernier_id in ids_vus:

                doublons += 1

                continue


            # Common JSON format
            message = {

                "id": dernier_id,

                "timestamp": datetime.now(
                    timezone.utc
                ).isoformat(),

                "user": post["account"]["acct"],

                "text": texte,

                "label": None,

                "source": "mastodon"

            }


            # --------------------------------------
            # DRY RUN OR KAFKA
            # --------------------------------------

            if producteur is None:

                print(
                    json.dumps(
                        message,
                        indent=2,
                        ensure_ascii=False
                    )
                )

            else:

                contenu = json.dumps(
                    message,
                    ensure_ascii=False
                ).encode("utf-8")

                producteur.send(
                    "tweets-raw",
                    contenu
                ).get(timeout=15)

                print(
                    f"Kafka a confirmé le post {message['id']}"
                )


            # Save processed ID
            ids_vus.add(dernier_id)

            if fichier_ids is not None:

                fichier_ids.write(
                    dernier_id + "\n"
                )

                fichier_ids.flush()


            nouveaux += 1
            total += 1


        # ------------------------------------------
        # STATISTICS
        # ------------------------------------------

        print(
            f"Posts affichés à ce passage : {nouveaux} "
            f"| Total : {total} "
            f"| Doublons ignorés : {doublons}"
        )

        time.sleep(args.interval)


# --------------------------------------------------
# 7. INTERRUPTION
# --------------------------------------------------

except KeyboardInterrupt:

    print(f"\nTotal de posts affichés : {total}")

    print(f"Doublons ignorés : {doublons}")


# --------------------------------------------------
# 8. CLEANUP
# --------------------------------------------------

finally:

    if fichier_ids is not None:

        fichier_ids.close()

    if producteur is not None:

        producteur.close()

        print("Connexion Kafka fermée.")
