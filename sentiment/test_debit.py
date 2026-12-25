import csv
import time

from textblob import TextBlob
from sentiment_function import sentiment, classer


def textblob(texte):
    return classer(TextBlob(texte).sentiment.polarity)


def mesurer(nom, fonction):
    nb = 0
    debut = time.perf_counter()
    with open("sentiment140_10000.csv", encoding="latin-1", newline="") as f:
        for ligne in csv.reader(f):
            texte = ligne[5]      # colonne "text"
            fonction(texte)
            nb += 1
    duree = time.perf_counter() - debut
    print(f"{nom:<10} {nb} tweets en {duree:.2f} s -> {nb / duree:.0f} tweets/s")


mesurer("VADER", sentiment)
mesurer("TextBlob", textblob)