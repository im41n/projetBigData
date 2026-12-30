import os
from datetime import datetime

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (from_json, col, current_timestamp, expr,
                                   explode, window)
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

PG = dict(host=os.getenv("PG_HOST", "localhost"),
          port=int(os.getenv("PG_PORT", "5432")),
          dbname="social", user="bigdata", password="bigdata")

# Période de chauffe : la règle de tendance n'est évaluée qu'après WARMUP_MIN
# minutes de flux, le temps que les 10 fenêtres d'historique existent.
# Pour une démonstration rapide : WARMUP_MIN=0 spark-submit ...
WARMUP_MIN = int(os.getenv("WARMUP_MIN", "10"))
DEBUT = datetime.now().replace(second=0, microsecond=0)

spark = (SparkSession.builder.appName("hashtags")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("id", StringType()), StructField("timestamp", StringType()),
    StructField("user", StringType()), StructField("text", StringType()),
    StructField("label", IntegerType()),
    StructField("source", StringType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "tweets-raw")
       .option("startingOffsets", "latest").load())

tweets = (raw.select(from_json(col("value").cast("string"), schema).alias("t"),
                     col("timestamp").alias("kafka_ts"))
          .select("t.*", "kafka_ts")
          .withColumn("event_time", current_timestamp())
          .withColumn("source", F.coalesce(col("source"),
              F.when(col("label").isNotNull(), F.lit("sentiment140"))
              .otherwise(F.lit("inconnu")))))

tags = (tweets
        .withColumn("tags", expr(r"regexp_extract_all(lower(text), '(#\\w+)', 1)"))
        .select("event_time", "source", explode("tags").alias("hashtag")))

counts = (tags.withWatermark("event_time", "2 minutes")
          .groupBy(window("event_time", "1 minute"), "source", "hashtag").count()
          .select(col("window.start").alias("window_start"), "source", "hashtag", "count"))


def write_batch(df, batch_id):
    rows = df.collect()
    if not rows:
        return
    conn = psycopg2.connect(**PG)
    try:
        with conn, conn.cursor() as cur:
            for r in rows:
                ws, tag, cnt = r["window_start"], r["hashtag"], int(r["count"])
                src = r["source"]
                # somme des 10 fenêtres précédentes (fenêtres absentes = 0)
                cur.execute(
                    "SELECT COALESCE(SUM(count),0) FROM hashtag_counts "
                    "WHERE source=%s AND hashtag=%s AND window_start < %s "
                    "AND window_start >= %s - interval '10 minutes'", (src, tag, ws, ws))
                avg = float(cur.fetchone()[0]) / 10.0
                # table 1 : un lot rejoué remplace ses lignes
                cur.execute(
                    "INSERT INTO hashtag_counts (window_start, source, hashtag, count) "
                    "VALUES (%s,%s,%s,%s) "
                    "ON CONFLICT (window_start, source, hashtag) DO UPDATE SET count = EXCLUDED.count",
                    (ws, src, tag, cnt))
                # règle de tendance, évaluée seulement après la période de chauffe
                chaud = (ws - DEBUT).total_seconds() >= WARMUP_MIN * 60
                is_trend = chaud and cnt > 3 * avg and cnt > 20
                print(f"{datetime.now():%H:%M:%S} [batch {batch_id}] {ws} {src} {tag} "
                      f"count={cnt} moy10={avg:.1f} chaud={chaud} tendance={is_trend}")
                if is_trend:  # table 2
                    cur.execute(
                        "INSERT INTO trends (window_start, source, hashtag, count, is_trending) "
                        "VALUES (%s,%s,%s,%s,TRUE) "
                        "ON CONFLICT (window_start, source, hashtag) DO UPDATE "
                        "SET count = EXCLUDED.count, is_trending = TRUE",
                        (ws, src, tag, cnt))
    finally:
        conn.close()


q1 = (counts.writeStream.outputMode("update")
      .foreachBatch(write_batch).queryName("hashtags").option("checkpointLocation", "checkpoints/hashtags").start())

# Comparaison envoyés / traités : messages par minute (console)
total = (tweets.withWatermark("event_time", "2 minutes")
         .groupBy(window("event_time", "1 minute")).count()
         .select(col("window.start").alias("window_start"), col("count").alias("messages")))
q2 = (total.writeStream.outputMode("update").format("console")
      .option("truncate", "false").queryName("total").start())


# Latence : heure de traitement Spark moins heure d'envoi enregistrée par Kafka
def lat_batch(df, batch_id):
    r = df.agg(F.count("*").alias("n"), F.avg("lat").alias("moy"),
               F.max("lat").alias("max")).first()
    if r["n"]:
        print(f"{datetime.now():%H:%M:%S} [latence] batch {batch_id} n={r['n']} "
              f"moy={r['moy']:.2f}s max={r['max']:.2f}s")


lat = tweets.select((F.col("event_time").cast("double")
                     - F.col("kafka_ts").cast("double")).alias("lat"))
q3 = (lat.writeStream.outputMode("append")
      .foreachBatch(lat_batch).queryName("latence").start())

spark.streams.awaitAnyTermination()