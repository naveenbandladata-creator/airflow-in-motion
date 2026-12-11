"""Spark job: does winning the toss help? One row per season. Runs inside the apache/spark container."""
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("ipl_toss").getOrCreate()
m = spark.read.option("multiLine", True).json("/data/matches/*.json")
print("matches read:", m.count())

res = (m.select(F.col("info.season").cast("string").alias("season"),
                F.col("info.toss.winner").alias("toss_winner"),
                F.col("info.toss.decision").alias("decision"),
                F.col("info.outcome.winner").alias("winner"))
        .where(F.col("winner").isNotNull())
        .groupBy("season")
        .agg(F.count("*").alias("matches"),
             F.sum((F.col("toss_winner") == F.col("winner")).cast("int")).alias("toss_winner_won"),
             F.sum((F.col("decision") == "field").cast("int")).alias("chose_to_field"))
        .orderBy("season"))
res.show(25, truncate=False)
res.coalesce(1).write.mode("overwrite").option("header", True).csv("/data/out/toss_by_season")
print("written to /data/out/toss_by_season")
spark.stop()
