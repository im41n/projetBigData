import streamlit as st
import pandas as pd
import psycopg2

st.set_page_config(page_title="Sujet 3 - Dashboard", layout="wide")
st.title("Surveillance en temps reel - Sujet 3")

def lire_table(requete, colonnes):
    try:
        connexion = psycopg2.connect(
            host="localhost",
            port=5432,
            dbname="social",
            user="bigdata",
            password="bigdata",
        )
        donnees = pd.read_sql_query(requete, connexion)
        connexion.close()
        return donnees
    except Exception as erreur:
        st.error(f"Connexion PostgreSQL impossible : {erreur}")
        return pd.DataFrame(columns=colonnes)

hashtags = lire_table(
    "SELECT window_start, hashtag, count FROM hashtag_counts ORDER BY window_start, hashtag",
    ["window_start", "hashtag", "count"],
)
trends = lire_table(
    "SELECT window_start, hashtag, count, is_trending FROM trends ORDER BY window_start, hashtag",
    ["window_start", "hashtag", "count", "is_trending"],
)
sentiments = lire_table(
    "SELECT window_start, positifs, negatifs, neutres FROM sentiment_by_window ORDER BY window_start",
    ["window_start", "positifs", "negatifs", "neutres"],
)

st.sidebar.header("Filtres")
options_hashtag = ["tous"]
if not hashtags.empty:
    options_hashtag += sorted(hashtags["hashtag"].dropna().unique().tolist())
filtre_hashtag = st.sidebar.selectbox("Hashtag", options_hashtag)
filtre_sentiment = st.sidebar.selectbox("Sentiment", ["tous", "positif", "negatif", "neutre"])

if filtre_hashtag == "tous":
    hashtags_filtres = hashtags
    trends_filtres = trends
else:
    hashtags_filtres = hashtags[hashtags["hashtag"] == filtre_hashtag]
    trends_filtres = trends[trends["hashtag"] == filtre_hashtag]

st.header("1. Overview")
st.write("Volume par minute")
if hashtags_filtres.empty:
    st.write("Aucune donnee pour le moment dans hashtag_counts.")
else:
    volume = hashtags_filtres.groupby("window_start", as_index=False)["count"].sum()
    st.bar_chart(volume, x="window_start", y="count")

st.header("2. Live Monitoring")
st.write("Dernieres minutes")
if hashtags_filtres.empty:
    st.write("Aucune donnee pour le moment dans hashtag_counts.")
else:
    st.dataframe(hashtags_filtres.tail(20))

st.header("3. Trend Analysis")
st.write("Hashtags les plus frequents")
if hashtags_filtres.empty:
    st.write("Aucune donnee pour le moment dans hashtag_counts.")
else:
    frequents = (
        hashtags_filtres.groupby("hashtag", as_index=False)["count"]
        .sum()
        .sort_values("count", ascending=False)
    )
    st.dataframe(frequents)
    if not trends_filtres.empty:
        st.write("Tendances detectees")
        st.dataframe(trends_filtres[trends_filtres["is_trending"] == True])

st.header("4. Sentiment Analysis")
st.write("Repartition positif / negatif / neutre")
if sentiments.empty:
    st.write("Aucune donnee pour le moment dans sentiment_by_window.")
else:
    st.bar_chart(sentiments.set_index("window_start"))

st.header("5. Filtres")
st.write(f"Hashtag choisi : {filtre_hashtag} | Sentiment choisi : {filtre_sentiment}")
st.write("Donnees lues depuis PostgreSQL, base social.")