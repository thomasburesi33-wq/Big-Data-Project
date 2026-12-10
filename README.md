# Big-Data-Project

Classement des pays et villes par commandes livrées

## Auteurs

- RULLAUD Nathan
- BURESI Thomas

## Prérequis

- Service Onyxia : VSCode-PySpark (Spark 4.3.0, Java 21, Python 3.14)
- Stockage : S3 Onyxia, les variables AWS_*, AWS_S3_ENDPOINT et KUBERNETES_NAMESPACE sont déjà injectées par le service
- Librairies Python : pyspark, duckdb (2.0.1), pandas
- aws CLI

## Dataset

- Nom : Messy E-Commerce Sales Dataset 2026 (afaqkhan091)
- Lien du dépôt Kaggle : https://www.kaggle.com/datasets/afaqkhan091/messy-e-commerce-sales-dataset-2026
- Licence : CC0: Public Domain
- Date de téléchargement : 23/11/2026
- Taille : 1,17 Mo, 12 180 lignes, 13 colonnes
- Fichier : data/ecommerce_retail_transactions_raw.csv

## Question métier

Quelles sont les villes et pays les plus performants en termes de commandes livrées ? Dans le brut les 7 pays sont écrits de 24 façons différentes et 4% des villes sont manquantes. On compare le classement sur les libellés bruts avec le classement après nettoyage pour mesurer l'impact de ces erreurs.

## Chemins S3

Buckets de chacun des membres avec ce que chacun a fait :

- s3://user-t-buresi-ece -> bucket de Thomas : premier dépôt du brut (bronze) et profilage
- s3://user-n-rullaud-ece -> bucket de Nathan : pipeline complet (bronze, silver, gold)

Les scripts utilisent $LAB_BUCKET_NAME, sinon $KUBERNETES_NAMESPACE. Préfixes utilisés :

- bronze/ecommerce_retail_transactions_raw.csv -> CSV brut, non modifié
- silver/orders/ -> données nettoyées (Parquet)
- silver/rejected/ -> lignes écartées (Parquet)
- gold/country_ranking/, gold/raw_label_ranking/, gold/city_ranking/ -> classements (Parquet)

## Reproduction

Toutes les commandes se lancent depuis la racine du dépôt, dans le terminal du service VSCode-PySpark.

```bash
git clone https://github.com/thomasburesi33-wq/Big-Data-Project.git
cd Big-Data-Project
pip install pyspark duckdb pandas
export LAB_BUCKET_NAME=$KUBERNETES_NAMESPACE # nom du bucket

./src/bronze/upload_raw.sh #bronze -> dépôt du CSV brut sur S3 + contrôle sha256
python src/bronze/profile_raw.py #profilage du brut avec DuckDB
./src/run_spark.sh src/silver/clean_silver.py #silver -> nettoyage PySpark
./src/run_spark.sh src/gold/build_gold.py #gold -> classements pays / libellés bruts / villes
aws s3 cp --recursive s3://$LAB_BUCKET_NAME/gold/country_ranking /tmp/gold_country
python src/verification/verify_duckdb.py data/ecommerce_retail_transactions_raw.csv /tmp/gold_country # vérification indépendante avec DuckDB
aws s3 ls --recursive s3://$LAB_BUCKET_NAME/ #contenu du bucket
```

**Relancer une étape :** chaque script écrit en mode overwrite, donc on peut relancer une étape seule, sans relancer l'intégralité du projet, à condition que l'étape précédente ait déjà tourné.

**Point de vigilance :** il faut toujours lancer Spark avec src/run_spark.sh. Le lanceur ajoute fs.s3a.path.style.access=true. Sans cette option, Spark met le bucket en sous-domaine, le certificat HTTPS d'Onyxia ne couvre pas ce nom, et on obtient l'erreur "Certificate … doesn't match" avec des réessais en boucle.

**Jetons S3 expirés :** relancer le service Onyxia ou réexporter les identifiants AWS_*.

**Résultat attendu :** la vérification affiche "RÉSULTAT : OK" si DuckDB et Spark donnent les mêmes chiffres. Les traces d'exécution sont dans evidence/.
