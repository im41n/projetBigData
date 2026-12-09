import argparse
import os

from postgres_writer import write_sentiment_batch
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

parser = argparse.ArgumentParser()
parser.add_argument("--source", choices=["dossier", "kafka"], default="dossier")
parser.add_argument("--dossier", default="data_test")
parser.add_argument("--bootstrap", default="localhost:9092")
parser.add_argument("--topic", default="tweets-raw")
args = parser.parse_args()

builder = (SparkSession.builder.appName("sentiment_requete2")
           .config("spark.sql.shuffle.partitions", "2"))
if args.source == "kafka":
    builder = builder.config("spark.jars.packages",
                             "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.addPyFile("sentiment_function.py")

# Contrat des messages : id, timestamp, user, text, label (0, 4 ou null)
# A remplacer par le schema de spark_streaming.py de M2 s'il est different.
schema = StructType([
    StructField("id", StringType()),
    StructField("timestamp", StringType()),
    StructField("user", StringType()),
    StructField("text", StringType()),
    StructField("label", IntegerType()),
])

if args.source == "kafka":
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", "latest")
           .load())
    tweets = raw.select(F.from_json(F.col("value").cast("string"), schema).alias("t")).select("t.*")
else:
    os.makedirs(args.dossier, exist_ok=True)
    tweets = spark.readStream.schema(schema).json(args.dossier)

# Meme regle que la requete 1 : temps d'evenement = heure d'arrivee
tweets = (tweets.where(F.col("text").isNotNull())
                .withColumn("event_time", F.current_timestamp()))


@F.udf(returnType=StringType())
def etiquette(texte):
    from sentiment_function import sentiment   # fonction unique du projet
    return sentiment(texte)[0]


scores = tweets.withColumn("sentiment", etiquette("text"))

resultat = (scores
            .withWatermark("event_time", "2 minutes")
            .groupBy(F.window("event_time", "1 minute"))
            .agg(F.count(F.when(F.col("sentiment") == "positif", 1)).alias("positifs"),
                 F.count(F.when(F.col("sentiment") == "negatif", 1)).alias("negatifs"),
                 F.count(F.when(F.col("sentiment") == "neutre", 1)).alias("neutres"))
            .select(F.col("window.start").alias("window_start"),
                    "positifs", "negatifs", "neutres"))

query = (resultat.writeStream
         .outputMode("update")
         .foreachBatch(write_sentiment_batch)
         .trigger(processingTime="10 seconds")
         .start())
query.awaitTermination()