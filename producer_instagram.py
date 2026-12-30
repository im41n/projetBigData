import json, os, requests
from kafka import KafkaProducer

TOKEN = os.environ["IG_TOKEN"]
FICHIER = "ig_envoyes.txt"

def lire(chemin, champs):
    url = "https://graph.facebook.com/v26.0/" + chemin
    params = {"fields": champs, "access_token": TOKEN}
    resultats = []
    while url:
        r = requests.get(url, params=params, timeout=30)
        if not r.ok:
            raise SystemExit(f"Erreur {r.status_code} : {r.json()}")
        page = r.json()
        resultats += page.get("data", [])
        url = page.get("paging", {}).get("next")
        params = None   # l'adresse suivante contient deja les parametres
    return resultats

vus = set()
if os.path.exists(FICHIER):
    with open(FICHIER) as f:
        vus = set(f.read().split())

producer = KafkaProducer(bootstrap_servers="localhost:9092",
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))
n = 0
for compte in lire("me/assigned_instagram_accounts", "id,username"):
    print("Compte :", compte.get("username"))
    for media in lire(compte["id"] + "/media", "id"):
        for c in lire(media["id"] + "/comments", "id,text,username,timestamp"):
            if c["id"] in vus:
                continue
            producer.send("tweets-raw", {"id": "instagram_" + c["id"],
                "timestamp": c.get("timestamp"), "user": c.get("username", "inconnu"),
                "text": c.get("text", ""), "label": None, "source": "instagram"}).get(timeout=30)
            with open(FICHIER, "a") as f:
                f.write(c["id"] + "\n")
            vus.add(c["id"])
            n += 1
producer.flush()
print(n, "commentaire(s) envoye(s)")
