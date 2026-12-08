from pyspark.sql import SparkSession
from pyspark.sql.functions import (from_json, col, current_timestamp, expr,
                                   explode, window, lower)
from pyspark.sql.types import StructType, StructField, StringType, LongType, IntegerType

spark = (SparkSession.builder.appName("hashtags")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("id", StringType()), StructField("timestamp", StringType()),
    StructField("user", StringType()), StructField("text", StringType()),
    StructField("label", IntegerType()),
])

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "localhost:9092")
       .option("subscribe", "tweets-raw")
       .option("startingOffsets", "latest").load())

tweets = (raw.select(from_json(col("value").cast("string"), schema).alias("t"),
                     col("timestamp").alias("kafka_ts"))
          .select("t.*", "kafka_ts")
          .withColumn("event_time", current_timestamp()))   # temps d'arrivée, pas la date 2009

tags = (tweets
        .withColumn("tags", expr(r"regexp_extract_all(lower(text), '(#\\w+)', 1)"))
        .select("event_time", explode("tags").alias("hashtag")))

counts = (tags.withWatermark("event_time", "2 minutes")
          .groupBy(window("event_time", "1 minute"), "hashtag").count()
          .select(col("window.start").alias("window_start"), "hashtag", "count"))

q = (counts.writeStream.outputMode("complete" if False else "update")
     .format("console").option("truncate", "false").start())
q.awaitTermination()