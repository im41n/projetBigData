# Sujet 3 - Surveillance des reseaux sociaux en temps reel

Pipeline Big Data de detection de tendances et d'analyse de sentiment :
producteurs Python -> Kafka -> Spark Structured Streaming -> PostgreSQL -> dashboard Streamlit.

## Architecture

- M1 collecte : rejeu Sentiment140 et flux live Mastodon vers le topic Kafka tweets-raw.
- M2 Kafka et Spark 1 : comptage des hashtags par fenetre d'une minute, detection des tendances et pic provoque.
- M3 sentiment : evaluation VADER et TextBlob, requete Spark 2 de sentiment par fenetre.
- M4 sortie : schema PostgreSQL, connecteur Spark vers PostgreSQL, dashboard Streamlit et integration.

Regle de tendance : count superieur a 3 fois la moyenne des 10 fenetres precedentes et count superieur a 20.
Sentiment VADER : positif si score > 0,05, negatif si score < -0,05, neutre entre les deux.
Spark utilise des fenetres d'une minute et un watermark de 2 minutes.

## Lancement

1. Demarrer Kafka et PostgreSQL :
   docker compose up -d

2. Creer le topic si besoin :
   docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic tweets-raw --partitions 1 --replication-factor 1

3. Creer les tables PostgreSQL depuis sql/schema.sql dans la base social.

4. Installer les dependances Python :
   pip install -r requirements.txt
   python -c "import nltk; nltk.download('vader_lexicon')"

5. Lancer les deux requetes Spark, chacune dans un terminal :
   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark/spark_streaming.py
   spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark/spark_sentiment.py --source kafka

   Pour une demonstration courte de la tendance, definir WARMUP_MIN=0 avant de lancer spark_streaming.py.

6. Lancer un producteur :
   python producer_replay.py --file sentiment140_100000.csv --limit 5000 --rate 10 --send
   python producer_mastodon.py --tag tech --send

7. Lancer le dashboard :
   streamlit run dashboard/app.py

8. Pic provoque pour tester la tendance :
   python spark/spike.py "#spiketest1" 100

## Resultats valides

- Integration complete testee : 5000 tweets en rejeu a 10/s plus 5 posts Mastodon live, sans perte.
- Total sentiment cumule apres les tests Jour 3 et Jour 4 : 6005 messages.
- Tendance provoquee : deux pics de 100 messages detectes, 3 secondes entre le debut du pic et la console Spark.
- Evaluation sentiment sur 100000 tweets : VADER 71,1 % d'accord hors neutres, TextBlob 68,5 %.

## Structure

- producer_replay.py, producer_mastodon.py, make_sample.py : collecte M1.
- spark/spark_streaming.py, spark/spike.py : Kafka, hashtags et tendances M2.
- sentiment/ : evaluation et fonction sentiment M3.
- spark/spark_sentiment.py, spark/postgres_writer.py : integration sentiment et ecriture PostgreSQL.
- dashboard/app.py, sql/schema.sql, interfaces.md : sortie M4.

## Demarrage
1. `docker compose up -d`
2. Creer le topic : `docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic tweets-raw --partitions 1 --replication-factor 1`
3. Activer Python : `source ~/bigdata/venv/bin/activate`
4. Spark : `spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark/spark_streaming.py`
5. Producteur (second terminal) : `python producteurs/producer_replay.py --limit 1000 --rate 10 --send`
6. Dashboard : `streamlit run dashboard/app.py`

## Base existante sans colonne source
`docker compose exec -T postgres psql -U bigdata -d social < sql/migration_source.sql`

## Instagram
`read -s -p "Jeton : " IG_TOKEN; export IG_TOKEN`, puis `python producer_instagram.py`, puis `unset IG_TOKEN`.
Ne jamais ecrire le jeton dans un fichier.
