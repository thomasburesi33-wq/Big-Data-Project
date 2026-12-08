#!/usr/bin/env python3
"""Vérification indépendante du gold avec DuckDB (autre moteur, autre logique).

On repart du CSV BRUT, sans les tables de correspondance ni le code Spark :
normalisation des pays par une règle SQL écrite à part, dédoublonnage, Quantity > 0,
statut Delivered. Puis on compare au gold produit par Spark.

Usage : python src/verification/verify_duckdb.py <csv_brut> <dossier_country_ranking_parquet>
"""
import datetime
import os
import sys

import duckdb

CSV, GOLD = sys.argv[1], sys.argv[2]
con = duckdb.connect()
print("=" * 72)
print(f"namespace={os.environ.get('KUBERNETES_NAMESPACE', '?')}  "
      f"{datetime.datetime.now():%Y-%m-%d %H:%M:%S}  duckdb={duckdb.__version__}")

check = con.execute(f"""
WITH raw AS (SELECT DISTINCT * FROM read_csv('{CSV}', header=true, all_varchar=true)),
norm AS (
  SELECT Order_ID,
         CASE upper(replace(Country, '.', ''))
           WHEN 'UAE' THEN 'United Arab Emirates'
           WHEN 'AU' THEN 'Australia' WHEN 'AUSTRALIA' THEN 'Australia'
           WHEN 'DE' THEN 'Germany'   WHEN 'GERMANY' THEN 'Germany'
           WHEN 'IN' THEN 'India'     WHEN 'INDIA' THEN 'India'
           WHEN 'CA' THEN 'Canada'    WHEN 'CANADA' THEN 'Canada'
           WHEN 'UK' THEN 'United Kingdom' WHEN 'UNITED KINGDOM' THEN 'United Kingdom'
           WHEN 'US' THEN 'United States'  WHEN 'USA' THEN 'United States'
           WHEN 'UNITED STATES' THEN 'United States'
         END AS country
  FROM raw
  WHERE Order_Status = 'Delivered' AND CAST(Quantity AS INT) > 0),
duck AS (SELECT country, count(DISTINCT Order_ID) AS n FROM norm GROUP BY 1),
spark AS (SELECT country, delivered_orders AS n FROM read_parquet('{GOLD}/*.parquet'))
SELECT coalesce(d.country, s.country) AS country, d.n AS duckdb, s.n AS spark,
       d.n = s.n AS identique
FROM duck d FULL JOIN spark s USING (country) ORDER BY duckdb DESC
""").fetchall()

print(f"{'pays':<22}{'duckdb':>8}{'spark':>8}  identique")
for c, dn, sn, ok in check:
    print(f"{str(c):<22}{str(dn):>8}{str(sn):>8}  {ok}")
ok = all(r[3] for r in check)
print("RÉSULTAT :", "OK - les deux moteurs donnent les mêmes chiffres" if ok
      else "ÉCART détecté")
sys.exit(0 if ok else 1)
