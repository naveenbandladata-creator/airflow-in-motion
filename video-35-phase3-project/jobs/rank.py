"""Ep 31. Runs of every batter in every season, from every ball since 2008. Runs inside the Spark container."""
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("rank_all_seasons").getOrCreate()
schema = ("info struct<dates:array<string>>, innings array<struct<overs:array<struct<"
          "deliveries:array<struct<batter:string, runs:struct<batter:int>>>>>>>")
matches = spark.read.schema(schema).option("multiLine", True).json("/balls/*.json")
balls = (matches
         .select(F.substring(F.col("info.dates")[0], 1, 4).alias("season"), F.explode("innings").alias("i"))
         .select("season", F.explode("i.overs").alias("o"))
         .select("season", F.explode("o.deliveries").alias("d"))
         .select("season", "d.batter", F.col("d.runs.batter").alias("runs"))).cache()
print("balls:", balls.count())
totals = balls.groupBy("season", "batter").agg(F.sum("runs").alias("runs"))
(totals.write.format("jdbc").mode("overwrite")
 .option("url", "jdbc:postgresql://postgres:5432/ipl").option("driver", "org.postgresql.Driver")
 .option("dbtable", "all_time_runs").option("user", os.environ["DB_USER"]).option("password", os.environ["DB_PASSWORD"])
 .save())
print("rows written to all_time_runs:", totals.count())
totals.orderBy(F.desc("runs")).show(3)
