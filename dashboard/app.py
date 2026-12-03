import streamlit as st
import pandas as pd

st.set_page_config(page_title="Sujet 3 - Dashboard", layout="wide")
st.title("Surveillance en temps reel - Sujet 3")

# Fausses donnees, au format exact des tables
hashtags = pd.DataFrame([
    {"window_start": "2026-12-03 10:00", "hashtag": "#maroc", "count": 45},
    {"window_start": "2026-12-03 10:00", "hashtag": "#tech", "count": 30},
    {"window_start": "2026-12-03 10:01", "hashtag": "#maroc", "count": 120},
])
sentiments = pd.DataFrame([
    {"window_start": "2026-12-03 10:00", "positifs": 20, "negatifs": 5, "neutres": 10},
    {"window_start": "2026-12-03 10:01", "positifs": 60, "negatifs": 15, "neutres": 20},
])

st.sidebar.header("Filtres")
filtre_hashtag = st.sidebar.selectbox("Hashtag", ["tous", "#maroc", "#tech"])
filtre_sentiment = st.sidebar.selectbox("Sentiment", ["tous", "positif", "negatif", "neutre"])

st.header("1. Overview")
st.write("Volume par minute")
st.bar_chart(hashtags, x="window_start", y="count")

st.header("2. Live Monitoring")
st.write("Dernieres minutes")
st.dataframe(hashtags.tail(5))

st.header("3. Trend Analysis")
st.write("Hashtags les plus frequents")
st.dataframe(hashtags.sort_values("count", ascending=False))

st.header("4. Sentiment Analysis")
st.write("Repartition positif / negatif / neutre")
st.bar_chart(sentiments.set_index("window_start"))

st.header("5. Filtres")
st.write(f"Hashtag choisi : {filtre_hashtag} | Sentiment choisi : {filtre_sentiment}")
st.write("Jour 1 : les filtres sont affiches, ils seront branches sur la base au jour 3.")