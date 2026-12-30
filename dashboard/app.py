import time
from datetime import timedelta

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="Surveillance reseaux sociaux", layout="wide")
st.title("Surveillance des reseaux sociaux en temps reel")


def connexion():
    return psycopg2.connect(
        host="localhost", port=5432, dbname="social",
        user="bigdata", password="bigdata",
    )


def lire_requete(sql, parametres):
    conn = connexion()
    try:
        return pd.read_sql(sql, conn, params=parametres)
    finally:
        conn.close()


try:
    hashtags_df = lire_requete(
        "SELECT DISTINCT hashtag FROM hashtag_counts ORDER BY hashtag", []
    )
    max_df = lire_requete(
        "SELECT MAX(window_start) AS derniere_fenetre FROM hashtag_counts", []
    )
except Exception as erreur:
    st.error(f"Connexion PostgreSQL impossible : {erreur}")
    st.stop()

st.sidebar.header("Filtres")
options_hashtag = ["tous"] + hashtags_df["hashtag"].tolist()
filtre_hashtag = st.sidebar.selectbox("Hashtag", options_hashtag)
filtre_periode = st.sidebar.selectbox(
    "Periode",
    ["tout", "5 dernieres minutes", "15 dernieres minutes", "60 dernieres minutes"],
)
filtre_source = st.sidebar.selectbox(
    "Source",
    ["toutes", "sentiment140", "mastodon", "twitter", "instagram", "inconnu"],
)
filtre_sentiment = st.sidebar.selectbox(
    "Sentiment", ["tous", "positifs", "negatifs", "neutres"]
)
rafraichissement = st.sidebar.checkbox("Rafraichissement automatique", value=False)
intervalle = st.sidebar.selectbox("Intervalle (secondes)", [5, 10, 30], index=1)

borne_periode = None
derniere_fenetre = max_df.iloc[0]["derniere_fenetre"]
if filtre_periode != "tout" and pd.notna(derniere_fenetre):
    minutes = int(filtre_periode.split()[0])
    borne_periode = pd.to_datetime(derniere_fenetre) - timedelta(minutes=minutes)


def requete_filtree(table, avec_hashtag, avec_source):
    conditions = []
    parametres = []
    if avec_hashtag and filtre_hashtag != "tous":
        conditions.append("hashtag = %s")
        parametres.append(filtre_hashtag)
    if avec_source and filtre_source != "toutes":
        conditions.append("source = %s")
        parametres.append(filtre_source)
    if borne_periode is not None:
        conditions.append("window_start >= %s")
        parametres.append(borne_periode)
    sql = f"SELECT * FROM {table}"
    if conditions:
        sql += " WHERE " + " AND ".join(conditions)
    sql += " ORDER BY window_start"
    return lire_requete(sql, parametres)


hashtag_counts = requete_filtree("hashtag_counts", avec_hashtag=True, avec_source=True)
trends = requete_filtree("trends", avec_hashtag=True, avec_source=True)
sentiment = requete_filtree("sentiment_by_window", avec_hashtag=False, avec_source=False)



for df in (hashtag_counts, trends, sentiment):
    if not df.empty:
        df["window_start"] = pd.to_datetime(df["window_start"])

st.header("1. Overview")
if hashtag_counts.empty:
    st.info("Aucune donnee pour le moment dans hashtag_counts.")
else:
    st.write("Volume par minute")
    st.bar_chart(hashtag_counts.groupby("window_start")["count"].sum())

st.header("2. Live Monitoring")
if hashtag_counts.empty:
    st.info("Aucune donnee pour le moment dans hashtag_counts.")
else:
    st.write("Dernieres lignes hashtag_counts")
    st.dataframe(hashtag_counts.tail(20), use_container_width=True)
if not sentiment.empty:
    st.write("Dernieres lignes sentiment_by_window")
    st.dataframe(sentiment.tail(20), use_container_width=True)

st.header("3. Trend Analysis")
if hashtag_counts.empty:
    st.info("Aucune donnee pour le moment dans hashtag_counts.")
else:
    frequents = hashtag_counts.groupby("hashtag")["count"].sum().sort_values(ascending=False)
    st.write("Hashtags les plus frequents")
    st.bar_chart(frequents.head(10))
st.write("Tendances detectees")
tendances = trends[trends["is_trending"] == True] if not trends.empty else trends
if tendances.empty:
    st.info("Aucune tendance detectee pour le moment.")
else:
    st.dataframe(tendances[["window_start", "source", "hashtag", "count"]], use_container_width=True)

st.header("4. Sentiment Analysis")
if sentiment.empty:
    st.info("Aucune donnee pour le moment dans sentiment_by_window.")
else:
    colonnes = ["positifs", "negatifs", "neutres"]
    if filtre_sentiment != "tous":
        colonnes = [filtre_sentiment]
    st.line_chart(sentiment.set_index("window_start")[colonnes])
    st.dataframe(sentiment, use_container_width=True)

st.header("5. Filtres")
st.write(f"Hashtag : {filtre_hashtag}")
st.write(f"Source : {filtre_source}")
st.write(f"Periode : {filtre_periode}")
st.write(f"Sentiment : {filtre_sentiment}")
st.write("Donnees lues depuis PostgreSQL, base social, filtres en requetes SQL parametrees.")

if rafraichissement:
    time.sleep(intervalle)
    st.rerun()