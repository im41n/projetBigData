import pandas as pd
from textblob import TextBlob
from sklearn.metrics import accuracy_score, precision_score, recall_score, f1_score

from sentiment_function import sentiment, classer

df = pd.read_csv("sentiment140_10000.csv",
                 encoding="latin-1", header=None,
                 names=["label", "id", "date", "query", "user", "text"])
verite = df.label.map({0: "negatif", 4: "positif"})


def vader(texte):
    return sentiment(texte)[0]


def textblob(texte):
    return classer(TextBlob(texte).sentiment.polarity)


# CONVENTION DES METRIQUES (a ne pas changer sans tout recalculer)
# - Classe de reference pour precision/rappel/F1 : "positif".
# - Accuracy, precision, rappel hors neutres, F1 : calcules uniquement
#   sur les tweets predits positif ou negatif (les neutres sont exclus).
#   Le F1 est donc coherent avec la precision et le rappel hors neutres.
# - Rappel global : calcule sur TOUS les tweets reellement positifs.
#   Un vrai positif predit neutre compte comme rate.
# - Part de neutres : mesuree a part.

def calculer(nom, fonction):
    pred = df.text.map(fonction)
    se_prononce = pred != "neutre"

    y_vrai = verite[se_prononce]
    y_pred = pred[se_prononce]

    return {
        "Outil": nom,
        "Accuracy": f"{accuracy_score(y_vrai, y_pred):.1%}",
        "Precision": f"{precision_score(y_vrai, y_pred, pos_label='positif'):.1%}",
        "Rappel (hors neutres)": f"{recall_score(y_vrai, y_pred, pos_label='positif'):.1%}",
        "F1 (hors neutres)": f"{f1_score(y_vrai, y_pred, pos_label='positif'):.1%}",
        "Rappel global": f"{recall_score(verite == 'positif', pred == 'positif'):.1%}",
        "Neutres": f"{(~se_prononce).mean():.1%}",
        "Se prononce": f"{se_prononce.sum()}",
    }


lignes = [calculer("VADER", vader), calculer("TextBlob", textblob)]
print(pd.DataFrame(lignes).to_string(index=False))
