import pandas as pd
from textblob import TextBlob

from sentiment_function import sentiment, classer

df = pd.read_csv("sentiment140_10000.csv",
                 encoding="latin-1", header=None,
                 names=["label", "id", "date", "query", "user", "text"])


def vader(texte):
    # Etiquette seule, issue de la fonction unique du projet
    return sentiment(texte)[0]


# Seuil TextBlob = 0.05 par cohérence avec VADER (choix de M3, non fixé par le guide)
# Il utilise la même fonction classer, donc le même seuil que VADER.
def textblob(texte):
    return classer(TextBlob(texte).sentiment.polarity)
# RÈGLE DES CLASSES
# Sentiment140 n'a que 2 classes (0 = négatif, 4 = positif).
# Le modèle en produit 3 (positif, négatif, neutre).
# - Les métriques sont calculées sur les prédictions positives et négatives seulement.
# - La part de prédictions neutres est mesurée à part.
# - Un tweet prédit neutre n'est ni un vrai positif ni une erreur cachée.

verite = df.label.map({0: "negatif", 4: "positif"})

print(f"{'Outil':<10} {'Accord (hors neutres)':<24} {'Part de neutres':<16}")
for nom, fonction in [("VADER", vader), ("TextBlob", textblob)]:
    pred = df.text.map(fonction)
    est_neutre = pred == "neutre"
    accord = (pred[~est_neutre] == verite[~est_neutre]).mean()
    print(f"{nom:<10} {accord:<24.1%} {est_neutre.mean():<16.1%}")


pred_vader = df.text.map(vader)
erreurs = df[(pred_vader != "neutre") & (pred_vader != verite)].copy()
erreurs["prediction"] = pred_vader[erreurs.index]
print("\nExemples de tweets mal classés par VADER :")
print(erreurs[["text", "label", "prediction"]].head(10).to_string())
print(erreurs[["text", "label", "prediction"]].iloc[10:20].to_string())