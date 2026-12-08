#!/usr/bin/env python3
"""Gold : classement des pays et villes par commandes livrées (PySpark).

Usage : python src/gold/build_gold.py [<entree_silver> <sortie_gold>]

Produit :
  gold/country_ranking   classement des 7 pays après nettoyage
  gold/raw_label_ranking classement "naïf" sur les 24 libellés bruts (avant nettoyage)
  gold/city_ranking      classement des villes (+ ligne des villes manquantes)
"""
import datetime
import os
import sys
import time

from pyspark.sql import SparkSession, Window, functions as F

BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE", "")
SRC = sys.argv[1] if len(sys.argv) > 1 else f"s3a://{BUCKET}/silver"
DST = sys.argv[2] if len(sys.argv) > 2 else f"s3a://{BUCKET}/gold"

t0 = time.time()
spark = SparkSession.builder.appName("bigdata-gold").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
print("=" * 72)
print(f"namespace={os.environ.get('KUBERNETES_NAMESPACE', '?')}  "
      f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}  spark={spark.version}")

delivered = spark.read.parquet(f"{SRC}/orders").filter(F.col("order_status") == "Delivered")


def ranked(df, key):
    w = Window.orderBy(F.desc("delivered_orders"), key)
    return (df.groupBy(key)
              .agg(F.countDistinct("order_id").alias("delivered_orders"),
                   F.round(F.sum("revenue_usd"), 2).alias("delivered_revenue_usd"))
              .withColumn("rank", F.row_number().over(w))
              .orderBy("rank"))


country = ranked(delivered, "country")
raw_label = ranked(delivered, "country_raw_label")
city = ranked(delivered.fillna({"shipping_city": "(ville manquante)"}), "shipping_city")

for name, df in [("country_ranking", country), ("raw_label_ranking", raw_label),
                 ("city_ranking", city)]:
    df.coalesce(1).write.mode("overwrite").parquet(f"{DST}/{name}")
    print(f"\n== {name} ==")
    df.show(30, truncate=False)

print(f"durée : {time.time() - t0:.1f} s")
spark.stop()
