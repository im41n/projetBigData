# Interfaces - Sujet 3

## Message Kafka
Topic : tweets-raw
Format JSON :
{"id", "timestamp", "user", "text", "label"}
- label = 0 ou 4 pour le rejeu Sentiment140
- label = null pour Mastodon

## Table 1 - hashtag_counts
- window_start : debut de fenetre
- hashtag : texte
- count : nombre
- Cle : window_start + hashtag

## Table 2 - trends
- window_start : debut de fenetre
- hashtag : texte
- count : nombre
- is_trending : vrai ou faux
- Cle : window_start + hashtag
- Regle : count > 3 x moyenne des 10 fenetres precedentes ET count > 20

## Table 3 - sentiment_by_window
- window_start : debut de fenetre
- positifs : nombre
- negatifs : nombre
- neutres : nombre
- Cle : window_start

## Spark
- Fenetre : 1 minute
- Watermark : 2 minutes
- Temps d'evenement : heure d'arrivee

## Sentiment VADER
- Positif : score > 0,05
- Negatif : score < -0,05
- Neutre : entre les deux

## Base PostgreSQL
- Hote : localhost
- Port : 5432
- Base : social
- Utilisateur : bigdata
- Mot de passe : bigdata