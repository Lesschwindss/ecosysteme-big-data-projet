# Pipeline Big Data 5G — Analyse comparative Paris (75) vs Essonne (91)

## Auteurs
* SCHWINDENHAMMER Lucas (`user-l-schwindenhammer-ece`)
* BROUCHON Arthur (`user-a-brouchon-ece`)

## Prérequis
* **Environnement Onyxia :** Service `vscode-pyspark` (4 vCPU, 4 GiB RAM) avec Apache Spark 4.0/4.1 (Scala 2.13), `kubectl` et `aws-cli` préinstallés.
* **Stockage objet S3 :** Identifiants S3 Onyxia actifs (`~/.aws/credentials`) avec accès en lecture/écriture au bucket personnel (`$KUBERNETES_NAMESPACE`) sur `s3.seaweedfs.adm.adaltas.cloud`.
* **Stack Python & Data :** Python 3.12 géré via `uv` (`pyproject.toml` / `uv.lock`), incluant `pyspark`, `duckdb` (extension `httpfs`) et `dbt-duckdb`.

## Jeu de données
* **Nom :** Observatoire du déploiement des réseaux mobiles — Sites 5G (Départements 75 Paris & 91 Essonne) (`only5g-dept-75-91.csv`)
* **URL :** `https://www.data.gouv.fr/datasets/donnees-sur-les-reseaux-mobiles` (Open Data ANFR)
* **Licence :** Licence Ouverte / Open Licence v2.0 (Etalab)
* **Date de téléchargement :** 2026-11-26
* **Taille :** 1,56 Mo (6 696 lignes, 23 colonnes, encodage `cp1252`, séparateur `;`)

## Problématique
Ce projet analyse comment les quatre opérateurs mobiles français (Orange, Free Mobile, Bouygues Telecom et SFR) déploient leurs infrastructures 5G entre un territoire urbain hyper-dense (Paris `075`) et un territoire périurbain et rural (Essonne `091`). L'étude mesure le volume d'émetteurs actifs, l'adoption de la bande cœur haute capacité (`5G NR 3500` MHz face aux bandes `700` et `2100` MHz), le taux de mutualisation des supports physiques et la dynamique annuelle d'activation. Le pipeline Medallion assure l'ingestion automatisée, l'isolation des anomalies en quarantaine, la gouvernance ACID via Apache Iceberg et le calcul reproductible des indicateurs analytiques.

## Chemins S3 (Bucket et préfixes)
* **Bucket :** `s3://$KUBERNETES_NAMESPACE/` (`s3://user-l-schwindenhammer-ece/` ou `s3://user-a-brouchon-ece/`)
* **Données brutes (Bronze) :** `s3://$KUBERNETES_NAMESPACE/bronze/only5g-dept-75-91.csv`
* **Données nettoyées et quarantaine (Silver) :**
  * `s3://$KUBERNETES_NAMESPACE/silver/emetteurs_5g.parquet/` (6 691 lignes valides)
  * `s3://$KUBERNETES_NAMESPACE/silver/quarantine/emetteurs_5g_invalid.parquet/` (5 lignes rejetées avec hauteur <= 0 m)
  * `s3://$KUBERNETES_NAMESPACE/warehouse/silver/emetteurs_5g/` (table Apache Iceberg partitionnée par `sta_nm_dpt`)
* **Données traitées analytiques (Gold) :**
  * `s3://$KUBERNETES_NAMESPACE/gold/gold_deploiement_operateur_dpt.parquet`
  * `s3://$KUBERNETES_NAMESPACE/gold/gold_mutualisation_supports.parquet`
  * `s3://$KUBERNETES_NAMESPACE/gold/gold_evolution_annuelle.parquet`
  * `s3://$KUBERNETES_NAMESPACE/gold/k8s_summary_5g.parquet`

## Procédure de reproduction (pour plus de détails voir le fichier "pipeline_execution.md")

### 1. Initialisation et redémarrage de session (Onyxia)
Après le lancement d'un service `vscode-pyspark` et la copie du bloc d'identifiants S3 (*Mon compte > Connexion S3*) dans `~/.aws/credentials` :
```bash
cd /home/onyxia/work
git clone https://github.com/Lesschwindss/ecosysteme-big-data-projet.git
cd ecosysteme-big-data-projet
source scripts/reload_env.sh
```
*(Le script `reload_env.sh` restaure l'environnement virtuel `uv`, exporte les clés temporaires S3, configure le secret persistant DuckDB `httpfs` et dépose `bronze/only5g-dept-75-91.csv` sur S3 s'il est absent.)*

### 2. Exécution complète du pipeline (Bronze -> Silver -> Gold)
```bash
# Étape A : Ingestion Bronze -> Silver, quarantaine et table Apache Iceberg (PySpark)
SPARK_MM=$(python3 -c "import pyspark; print('.'.join(pyspark.__version__.split('.')[:2]))")
spark-submit --master "local[*]" \
  --packages "org.apache.iceberg:iceberg-spark-runtime-${SPARK_MM}_2.13:1.11.0" \
  src/ecosysteme_big_data_projet/bronze_to_silver_iceberg.py

# Étape B : Modélisation Gold en étoile, tests qualité et export Parquet S3 (dbt + DuckDB)
cd src/dbt_project
uv run dbt build
duckdb bigdata_5g.duckdb -c "
COPY main_gold.gold_deploiement_operateur_dpt TO 's3://$LAB_BUCKET_NAME/gold/gold_deploiement_operateur_dpt.parquet' (FORMAT parquet);
COPY main_gold.gold_mutualisation_supports TO 's3://$LAB_BUCKET_NAME/gold/gold_mutualisation_supports.parquet' (FORMAT parquet);
COPY main_gold.gold_evolution_annuelle TO 's3://$LAB_BUCKET_NAME/gold/gold_evolution_annuelle.parquet' (FORMAT parquet);
"
cd ../..

# Étape C : Vérification indépendante (Python pur vs Gold S3) et benchmarks moteurs
uv run python src/ecosysteme_big_data_projet/independent_check.py
spark-submit --master "local[*]" src/ecosysteme_big_data_projet/benchmark_engines.py
```

### 3. Orchestration Kubernetes et nettoyage
```bash
aws configure export-credentials --profile 'default' --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/s3.env
kubectl create secret generic s3-credentials-5g --from-env-file=/tmp/s3.env && rm -f /tmp/s3.env
envsubst < k8s/configmap-pipeline.yaml | kubectl apply -f -
kubectl apply -f k8s/job-5g-pipeline.yaml
kubectl wait --for=condition=complete job/pipeline-5g-gold --timeout=180s
kubectl logs job/pipeline-5g-gold

# Méthode de redémarrage / nettoyage du cluster
kubectl delete -f k8s/job-5g-pipeline.yaml
kubectl delete configmap pipeline-5g-config
kubectl delete secret s3-credentials-5g
```