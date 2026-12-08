#!/usr/bin/env python3
"""Silver : nettoyage du CSV brut (bronze) avec PySpark.

Usage (sur Onyxia, depuis la racine du dépôt) :
    python src/silver/clean_silver.py
    python src/silver/clean_silver.py <entree_csv> <sortie_silver>   # chemins s3a:// ou locaux

Règles appliquées (chaque règle affiche le nombre de lignes touchées) :
  R1 doublons exacts supprimés
  R2 Order_Date : 5 formats -> type date
  R3 Country : 24 libellés -> 7 pays (table src/silver/country_mapping.csv)
  R4 Payment_Method : 20 libellés -> 6 moyens (table src/silver/payment_mapping.csv)
  R5 Quantity <= 0 : lignes écartées vers silver/rejected/
  R6 Shipping_City vide : conservée à NULL + drapeau city_missing
  R7 Discount_Percent vide : conservé à NULL + drapeau discount_missing (0 pour le CA)
  R8 Customer_Rating vide : conservé à NULL (pas d'imputation)
"""
import datetime
import os
import sys
import time

import pandas as pd
from pyspark.sql import SparkSession, functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE", "")
SRC = sys.argv[1] if len(sys.argv) > 1 else \
    f"s3a://{BUCKET}/bronze/ecommerce_retail_transactions_raw.csv"
DST = sys.argv[2] if len(sys.argv) > 2 else f"s3a://{BUCKET}/silver"

t0 = time.time()
spark = SparkSession.builder.appName("bigdata-silver").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

print("=" * 72)
print(f"namespace={os.environ.get('KUBERNETES_NAMESPACE', '?')}  "
      f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}  spark={spark.version}  "
      f"master={spark.sparkContext.master}")
print(f"entrée : {SRC}\nsortie : {DST}")

raw = spark.read.csv(SRC, header=True, inferSchema=False)  # tout en texte
# Spark ignore la casse des noms de colonnes : on renomme tout le brut en *_raw
raw = raw.toDF(*[c.lower() + "_raw" for c in raw.columns])
n_raw = raw.count()
print(f"lignes brutes : {n_raw}")

# R1 doublons exacts
df = raw.dropDuplicates()
n_dedup = df.count()
print(f"R1 doublons exacts supprimés : {n_raw - n_dedup}")

# R2 dates (formats repérés au profilage, non ambigus : vérifié sur les valeurs > 12)
d = F.trim("order_date_raw")
df = df.withColumn("order_date", F.coalesce(
    F.when(d.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(d, "yyyy-MM-dd")),
    F.when(d.rlike(r"^\d{4}/\d{2}/\d{2}$"), F.to_date(d, "yyyy/MM/dd")),
    F.when(d.rlike(r"^\d{2}-\d{2}-\d{4}$"), F.to_date(d, "MM-dd-yyyy")),
    F.when(d.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(d, "dd/MM/yyyy")),
    F.when(d.rlike(r"^\d{1,2} [A-Za-z]{3} \d{4}$"), F.to_date(d, "d MMM yyyy")),
))
fmt = (df.withColumn("fmt", F.regexp_replace(F.regexp_replace("order_date_raw", "[0-9]", "9"),
                                             "[A-Za-z]", "A"))
         .groupBy("fmt").count().orderBy(F.desc("count")).collect())
print("R2 formats de date convertis :", {r["fmt"]: r["count"] for r in fmt})
print(f"   dates non convertibles : {df.filter(F.col('order_date').isNull()).count()}")

# R3 / R4 tables de correspondance (lues localement puis diffusées aux exécuteurs)
cmap = spark.createDataFrame(pd.read_csv(os.path.join(HERE, "country_mapping.csv"),
                                         keep_default_na=False))
pmap = spark.createDataFrame(pd.read_csv(os.path.join(HERE, "payment_mapping.csv"),
                                         keep_default_na=False))
canon_c = {r[0] for r in cmap.select("country").collect()}
n_c = df.filter(~F.col("country_raw").isin(list(canon_c))).count()
cmap = cmap.withColumnRenamed("country_raw", "label")
df = (df.join(F.broadcast(cmap), df["country_raw"] == cmap["label"], "left").drop("label"))
print(f"R3 Country réécrit vers le libellé canonique : {n_c} lignes ; "
      f"non mappées : {df.filter(F.col('country').isNull()).count()}")

canon_p = {r[0] for r in pmap.select("payment_method").collect()}
n_p = df.filter(~F.col("payment_method_raw").isin(list(canon_p))).count()
pmap = pmap.withColumnRenamed("payment_raw", "label")
df = df.join(F.broadcast(pmap), df["payment_method_raw"] == pmap["label"], "left").drop("label")
print(f"R4 Payment_Method réécrit : {n_p} lignes ; "
      f"non mappées : {df.filter(F.col('payment_method').isNull()).count()}")

# typage
df = (df.withColumn("quantity", F.col("quantity_raw").cast("int"))
        .withColumn("unit_price_usd", F.col("unit_price_usd_raw").cast("double"))
        .withColumn("discount_percent", F.col("discount_percent_raw").cast("double"))
        .withColumn("customer_rating", F.col("customer_rating_raw").cast("double")))

# R5 quantités invalides -> rejet
rejected = df.filter(F.col("quantity") <= 0) \
             .withColumn("reject_reason", F.lit("quantity<=0"))
df = df.filter(F.col("quantity") > 0)
n_rej = rejected.count()
print(f"R5 Quantity <= 0 écartées : {n_rej}")

# R6 / R7 / R8 drapeaux
df = (df.withColumn("shipping_city", F.when(F.trim("shipping_city_raw") != "",
                                            F.trim("shipping_city_raw")))
        .withColumn("city_missing", F.col("shipping_city").isNull())
        .withColumn("discount_missing", F.col("discount_percent").isNull())
        .withColumn("revenue_usd", F.round(F.col("quantity") * F.col("unit_price_usd") *
                    (1 - F.coalesce("discount_percent", F.lit(0.0)) / 100), 2)))
stats = df.agg(F.sum(F.col("city_missing").cast("int")).alias("c"),
               F.sum(F.col("discount_missing").cast("int")).alias("d"),
               F.sum(F.col("customer_rating").isNull().cast("int")).alias("r")).first()
print(f"R6 Shipping_City manquante (gardée, drapeau) : {stats['c']}")
print(f"R7 Discount_Percent manquant (gardé, drapeau) : {stats['d']}")
print(f"R8 Customer_Rating manquant (gardé NULL) : {stats['r']}")

silver = df.select(
    F.col("order_id_raw").alias("order_id"), F.col("customer_id_raw").alias("customer_id"),
    "order_date", F.col("product_category_raw").alias("product_category"),
    F.col("product_name_raw").alias("product_name"), "quantity", "unit_price_usd",
    "discount_percent", "discount_missing", "revenue_usd", "payment_method",
    "shipping_city", "city_missing", "country", "country_iso2", F.col("country_raw").alias("country_raw_label"),
    F.col("order_status_raw").alias("order_status"), "customer_rating")

silver.write.mode("overwrite").parquet(f"{DST}/orders")
rejected.write.mode("overwrite").parquet(f"{DST}/rejected")
n_out = spark.read.parquet(f"{DST}/orders").count()
print(f"lignes silver écrites : {n_out}  (contrôle : {n_raw} - {n_raw - n_dedup} "
      f"- {n_rej} = {n_raw - (n_raw - n_dedup) - n_rej})")
print(f"durée : {time.time() - t0:.1f} s")
spark.stop()
