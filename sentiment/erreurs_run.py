import sys
from collections import Counter

import pandas as pd

from sentiment_function import sentiment

FICHIER = sys.argv[1] if len(sys.argv) > 1 else "sentiment140_10000.csv"
df = pd.read_csv(FICHIER, encoding="latin-1", header=None,
                 names=["label", "id", "date", "query", "user", "text"])
print(f"Fichier : {FICHIER} ({len(df)} tweets)")

verite = df.label.map({0: "negatif", 4: "positif"})
res = df.text.map(sentiment)
df["pred"] = res.map(lambda r: r[0])
df["score"] = res.map(lambda r: r[1])

se_prononce = df[df.pred != "neutre"]
erreurs = se_prononce[se_prononce.pred != verite[se_prononce.index]]

neg_vu_pos = erreurs[(erreurs.label == 0) & (erreurs.pred == "positif")]
pos_vu_neg = erreurs[(erreurs.label == 4) & (erreurs.pred == "negatif")]

print(f"Tweets ou VADER se prononce : {len(se_prononce)}")
print(f"Erreurs totales             : {len(erreurs)}")
print(f"  negatif juge positif      : {len(neg_vu_pos)} ({len(neg_vu_pos)/len(erreurs):.1%})")
print(f"  positif juge negatif      : {len(pos_vu_neg)} ({len(pos_vu_neg)/len(erreurs):.1%})")

# Mots les plus frequents dans les erreurs (hors mots tres courts)
def mots(serie):
    c = Counter()
    for t in serie:
        c.update(w for w in t.lower().split() if len(w) > 3 and not w.startswith(("@", "http")))
    return c.most_common(15)

print("\nMots frequents : negatifs juges positifs")
print(mots(neg_vu_pos.text))
print("\nMots frequents : positifs juges negatifs")
print(mots(pos_vu_neg.text))

# Exemples aleatoires (graine fixe = reproductible)
print("\n10 erreurs au hasard :")
print(erreurs.sample(10, random_state=42)[["text", "label", "pred"]].to_string())