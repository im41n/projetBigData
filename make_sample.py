import argparse
import csv
import random
from pathlib import Path

options = argparse.ArgumentParser(
    description="Cree un echantillon equilibre (moitie negatifs, moitie positifs) de Sentiment140"
)
options.add_argument("--size", type=int, default=100000, help="nombre total de tweets (pair)")
options.add_argument(
    "--source",
    default=str(Path.home() / "Downloads" / "archive" / "training.1600000.processed.noemoticon.csv"),
    help="chemin du fichier Sentiment140 d'origine",
)
options.add_argument(
    "--output",
    default=None,
    help="fichier a creer (par defaut sentiment140_<size>.csv a cote du script)",
)
args = options.parse_args()

if args.size < 2 or args.size % 2:
    options.error("--size doit etre un nombre pair superieur a zero")

par_classe = args.size // 2
source = Path(args.source)
if not source.exists():
    raise SystemExit(f"Fichier source introuvable : {source}")

if args.output:
    sortie = Path(args.output)
else:
    sortie = Path(__file__).with_name(f"sentiment140_{args.size}.csv")

groupes = {"0": [], "4": []}
choisis = {}  # id -> (label, texte) des tweets deja retenus
doublons_identiques = 0  # meme id, meme label, meme texte
doublons_conflit = 0  # meme id mais label ou texte different

with source.open(encoding="latin-1", newline="") as fichier:
    for tweet in csv.reader(fichier):
        # Meme filtre que producer_replay.py : 6 colonnes, id et texte non vides
        if len(tweet) != 6 or not tweet[1].strip() or not tweet[5].strip():
            continue

        label = tweet[0]
        if label not in groupes or len(groupes[label]) >= par_classe:
            continue

        # Un identifiant ne doit apparaitre qu'une seule fois dans l'echantillon
        if tweet[1] in choisis:
            if choisis[tweet[1]] == (label, tweet[5]):
                doublons_identiques += 1
            else:
                doublons_conflit += 1
            continue

        choisis[tweet[1]] = (label, tweet[5])
        groupes[label].append(tweet)

        if len(groupes["0"]) == par_classe and len(groupes["4"]) == par_classe:
            break

tweets = groupes["0"] + groupes["4"]
if len(tweets) != args.size:
    raise SystemExit(
        f"Echantillon incomplet : {len(groupes['0'])} negatifs et {len(groupes['4'])} positifs trouves."
    )

# Graine fixe : on retrouve exactement le meme ordre a chaque lancement
random.Random(42).shuffle(tweets)

with sortie.open("w", encoding="latin-1", newline="") as fichier:
    csv.writer(fichier).writerows(tweets)

# Verification en relisant le fichier ecrit
relus = {"0": 0, "4": 0}
ids = set()
with sortie.open(encoding="latin-1", newline="") as fichier:
    for tweet in csv.reader(fichier):
        relus[tweet[0]] += 1
        ids.add(tweet[1])

print("Tweets negatifs :", relus["0"])
print("Tweets positifs :", relus["4"])
print("Total ecrit     :", relus["0"] + relus["4"])
print("IDs distincts   :", len(ids))
print("Doublons ecartes (meme id, meme label et texte) :", doublons_identiques)
print("Doublons ecartes (meme id, label ou texte different) :", doublons_conflit)
print("Fichier cree    :", sortie.resolve())