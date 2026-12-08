from nltk.sentiment.vader import SentimentIntensityAnalyzer

# Seuils fixes du projet : ne pas les changer sans refaire toutes les mesures.
SEUIL = 0.05

_sia = SentimentIntensityAnalyzer()


def classer(score):
    """Transforme un score (-1 a +1) en etiquette."""
    if score > SEUIL:
        return "positif"
    if score < -SEUIL:
        return "negatif"
    return "neutre"


def sentiment(texte):
    """Fonction unique du projet : texte -> (etiquette, score compound VADER)."""
    score = _sia.polarity_scores(texte)["compound"]
    return classer(score), score