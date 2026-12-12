# Guide Complet d'Exécution et de Reproductibilité sur Onyxia

Ce document détaille la procédure opérationnelle complète permettant de déployer, exécuter, vérifier et redémarrer le pipeline Big Data 5G sur la plateforme **Onyxia** (`vscode-pyspark`), depuis l'ingestion brute sur S3 jusqu'à l'orchestration batch sur Kubernetes.

---

## Architecture du flux d'exécution

1. **Couche Bronze (`bronze/`) :** Stockage du fichier CSV brut ANFR (`only5g-dept-75-91.csv`, 1,56 Mo, encodage `cp1252`) sur le stockage objet S3 (`s3.seaweedfs.adm.adaltas.cloud`).
2. **Couche Silver (`silver/` et `warehouse/`) :** Nettoyage distribué sous **PySpark**, typage strict via schéma `StructType`, isolation des 5 lignes aberrantes (`hauteur <= 0` m) en quarantaine, écriture Parquet et gestion transactionnelle **Apache Iceberg** (partitionnement par département, évolution de schéma et *Time Travel*).
3. **Couche Gold (`gold/`) :** Modélisation dimensionnelle en étoile (dimensions `dim_operateur`, `dim_support` et table de faits `fct_emetteurs_5g`), exécution des 12 tests de qualité sous **dbt-duckdb** et export des trois tables de marts au format Parquet sur S3.
4. **Validation & Orchestration :** Contrôle d'intégrité indépendant en Python standard (`independent_check.py`), benchmarks comparatifs DuckDB vs PySpark (`benchmark_engines.py`) et exécution déclarative d'un Job **Kubernetes** (`batch/v1`).

---

## Étape 1 : Démarrage ou redémarrage d'un pod Onyxia

À chaque ouverture d'un nouveau service `vscode-pyspark` (configuration recommandée : **4 vCPU, 4 GiB RAM**), les conteneurs étant éphémères, suivez ces trois opérations dans un terminal VS Code :

### 1.1 Récupérer le dépôt GitHub
```bash
cd /home/onyxia/work
if [ -d "ecosysteme-big-data-projet" ]; then
  cd ecosysteme-big-data-projet && git pull
else
  git clone https://github.com/Lesschwindss/ecosysteme-big-data-projet.git
  cd ecosysteme-big-data-projet
fi
```

### 1.2 Configurer les identifiants S3 temporaires
1. Ouvrez le portail web Onyxia, cliquez sur **S3** puis sur **paramètres**.
2. Copiez le bloc de commandes shell (`mkdir -p ~/.aws ... cat > ~/.aws/credentials ...`).
3. Collez-le et exécutez-le dans le terminal VS Code.

### 1.3 Initialiser l'environnement avec `reload_env.sh`
```bash
source scripts/reload_env.sh
```
Ce script effectue automatiquement quatre actions :
* Exporte les variables `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT` et `LAB_BUCKET_NAME` (`$KUBERNETES_NAMESPACE`).
* Synchronise l'environnement virtuel Python (`.venv`) via `uv sync`.
* Crée ou met à jour le secret persistant `s3_onyxia_connection` dans DuckDB avec l'extension `httpfs`.
* Vérifie la présence de `bronze/only5g-dept-75-91.csv` dans votre bucket S3 personnel et l'importe automatiquement s'il est absent.

---

## Étape 2 : Ingestion des données brutes (Couche Bronze)

Si vous souhaitez vérifier manuellement le dépôt du fichier brut sur S3 :

```bash
aws s3 --profile 'default' cp only5g-dept-75-91.csv "s3://$LAB_BUCKET_NAME/bronze/only5g-dept-75-91.csv"

echo "=== ONYXIA NAMESPACE: $KUBERNETES_NAMESPACE | DATE: $(date '+%Y-%m-%d %H:%M:%S %Z') ===" && \
aws s3 --profile 'default' ls "s3://$LAB_BUCKET_NAME/bronze/" --human-readable
```

**Résultat attendu :** Présence du fichier `only5g-dept-75-91.csv` d'une taille de `1.5 MiB` (1,56 Mo) dans `s3://<namespace>/bronze/`.

---

## Étape 3 : Transformation Silver et gouvernance Apache Iceberg (PySpark)

Exécutez le job PySpark `bronze_to_silver_iceberg.py` en chargeant dynamiquement le connecteur Iceberg correspondant à la version Spark installée sur le conteneur :

```bash
SPARK_MM=$(python3 -c "import pyspark; print('.'.join(pyspark.__version__.split('.')[:2]))")
echo "Version Spark détectée : $SPARK_MM"

echo "=== ONYXIA NAMESPACE: $KUBERNETES_NAMESPACE | DATE: $(date '+%Y-%m-%d %H:%M:%S %Z') ===" && \
spark-submit --master "local[*]" \
  --packages "org.apache.iceberg:iceberg-spark-runtime-${SPARK_MM}_2.13:1.11.0" \
  src/ecosysteme_big_data_projet/bronze_to_silver_iceberg.py
```

*(Note : Si `python3` système ne trouve pas `pyspark`, remplacez `${SPARK_MM}` directement par `4.0` ou `4.1` selon la sortie de `pyspark --version`.)*

**Opérations exécutées et sorties attendues :**
* **Bilan qualité :** `Lignes brutes : 6696 | Valides : 6691 | Quarantaine : 5`.
* **Écritures S3 Parquet :**
  * `s3://$LAB_BUCKET_NAME/silver/emetteurs_5g.parquet` (6 691 lignes).
  * `s3://$LAB_BUCKET_NAME/silver/quarantine/emetteurs_5g_invalid.parquet` (5 lignes avec `sup_nm_haut <= 0`).
* **Table Apache Iceberg (`lab.silver.emetteurs_5g`) :**
  * Partitionnement sur `sta_nm_dpt` (`075` et `091`).
  * Évolution de schéma (`ALTER TABLE ... ADD COLUMN densite_secteurs STRING`) et mise à jour créant un second snapshot.
  * Vérification *Time Travel* (`VERSION AS OF <first_snapshot_id>`) retournant `6691` lignes et inspection des manifestes Parquet (`lab.silver.emetteurs_5g.files`).

---

## Étape 4 : Modélisation analytique en étoile et tests qualité (dbt + DuckDB)

### 4.1 Exécution des modèles et tests dbt
```bash
cd /home/onyxia/work/ecosysteme-big-data-projet/src/dbt_project

echo "=== ONYXIA NAMESPACE: $KUBERNETES_NAMESPACE | DATE: $(date '+%Y-%m-%d %H:%M:%S %Z') ===" && \
uv run dbt build
```

**Ce que construit `dbt build` :**
* **Staging (`main_silver`) :** Vue `stg_emetteurs_5g` (dédoublonnage via `QUALIFY row_number()` sur `(operateur, support_id, bande_frequence)`).
* **Tests qualité (12 tests) :** 11 tests génériques (`unique`, `not_null`, `accepted_values` sur `emetteur_id`, `operateur`, `departement`, `bande_frequence`, `statut`) et 1 test singulier (`assert_operational_has_date.sql` garantissant qu'aucun émetteur opérationnel n'a une date d'activation nulle).
* **Marts Gold (`main_gold`) :**
  * Dimensions `dim_operateur` et `dim_support`.
  * Table de faits `fct_emetteurs_5g`.
  * Tables analytiques `gold_deploiement_operateur_dpt`, `gold_mutualisation_supports` et `gold_evolution_annuelle`.

### 4.2 Export des tables Gold vers S3 et inspection des résultats
```bash
duckdb bigdata_5g.duckdb -c "
COPY main_gold.gold_deploiement_operateur_dpt TO 's3://$LAB_BUCKET_NAME/gold/gold_deploiement_operateur_dpt.parquet' (FORMAT parquet);
COPY main_gold.gold_mutualisation_supports TO 's3://$LAB_BUCKET_NAME/gold/gold_mutualisation_supports.parquet' (FORMAT parquet);
COPY main_gold.gold_evolution_annuelle TO 's3://$LAB_BUCKET_NAME/gold/gold_evolution_annuelle.parquet' (FORMAT parquet);
SELECT * FROM main_gold.gold_deploiement_operateur_dpt;
SELECT * FROM main_gold.gold_mutualisation_supports;
"

cd /home/onyxia/work/ecosysteme-big-data-projet
```

### 4.3 Vérification de l'arborescence S3 complète
```bash
echo "=== ONYXIA NAMESPACE: $KUBERNETES_NAMESPACE | DATE: $(date '+%Y-%m-%d %H:%M:%S %Z') ===" && \
aws s3 --profile 'default' ls "s3://$LAB_BUCKET_NAME/" --recursive
```

---

## Étape 5 : Vérification indépendante et benchmarks de performance

Cette étape valide l'exactitude mathématique des agrégats Gold sans dépendre de Spark ni de dbt, puis mesure les temps d'exécution des différents moteurs et formats de stockage sur S3 :

```bash
cd /home/onyxia/work/ecosysteme-big-data-projet

echo "=== ONYXIA NAMESPACE: $KUBERNETES_NAMESPACE | DATE: $(date '+%Y-%m-%d %H:%M:%S %Z') ===" && \
uv run python src/ecosysteme_big_data_projet/independent_check.py && \
spark-submit --master "local[*]" src/ecosysteme_big_data_projet/benchmark_engines.py
```

**Sorties attendues :**
* `independent_check.py` : Recalcule les comptages totaux, actifs et 3500 MHz par département et opérateur en Python standard (`csv.DictReader`) depuis le CSV brut et affiche `[SUCCES] Concordance à 100 % entre le fichier brut et la couche Gold.`
* `benchmark_engines.py` : Affiche les 5 durées comparatives (DuckDB CSV vs Parquet S3, PySpark `inferSchema=True` vs `StructType` explicite et requête Parquet Silver).

---

## Étape 6 : Orchestration déclarative sur Kubernetes (`k8s/`)

Les manifestes dans `k8s/` déploient un Job batch autonome (`python:3.12-slim` + `duckdb`) lisant la couche Silver S3 pour produire `gold/k8s_summary_5g.parquet`.

### 6.1 Création du Secret temporaire et lancement du Job
```bash
cd /home/onyxia/work/ecosysteme-big-data-projet

# 1. Extraction sécurisée des clés S3 temporaires (jamais versionnées dans Git)
aws configure export-credentials --profile 'default' --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > /tmp/s3.env
kubectl create secret generic s3-credentials-5g --from-env-file=/tmp/s3.env
rm -f /tmp/s3.env

# 2. Application déclarative du ConfigMap (adapté au namespace actif) et du Job
envsubst < k8s/configmap-pipeline.yaml | kubectl apply -f -
kubectl apply -f k8s/job-5g-pipeline.yaml

# 3. Attente de fin d'exécution et consultation des logs
kubectl wait --for=condition=complete job/pipeline-5g-gold --timeout=180s
echo "=== ONYXIA NAMESPACE: $KUBERNETES_NAMESPACE | DATE: $(date '+%Y-%m-%d %H:%M:%S %Z') ===" && \
kubectl get configmap,job,pods -l job-name=pipeline-5g-gold && \
kubectl logs job/pipeline-5g-gold
```

### 6.2 Nettoyage et relance du Job Kubernetes
Les objets `Job` Kubernetes étant immuables sur leur spécification de pod, supprimez les ressources avant toute relance :

```bash
kubectl delete -f k8s/job-5g-pipeline.yaml
kubectl delete configmap pipeline-5g-config
kubectl delete secret s3-credentials-5g
```

---

## Dépannage rapide

| Symptôme | Cause probable | Résolution |
| :--- | :--- | :--- |
| `ExpiredToken` ou `AccessDenied` sur S3 / DuckDB / Spark | Les identifiants temporaires Onyxia ont expiré (durée limitée) | Recoller le bloc *Connexion S3* depuis Onyxia dans `~/.aws/credentials`, puis relancer `source scripts/reload_env.sh` |
| `ClassNotFoundException: IcebergSparkSessionExtensions` | Version Spark (`4.0` vs `4.1`) différente dans `--packages` | Vérifier `pyspark --version` et passer `--packages "org.apache.iceberg:iceberg-spark-runtime-<MM>_2.13:1.11.0"` |
| `Job pipeline-5g-gold` en échec (`CreateContainerConfigError`) | `Secret` `s3-credentials-5g` ou `ConfigMap` non créé avant le Job | Vérifier `kubectl get secret,configmap` et réexécuter l'étape 6.1 |
| Réinitialisation complète de la base locale dbt | Fichier `bigdata_5g.duckdb` corrompu ou verrouillé | Exécuter `rm -f src/dbt_project/bigdata_5g.duckdb*` puis relancer `uv run dbt build` |
