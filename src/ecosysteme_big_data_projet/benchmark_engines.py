import configparser
import os
import time
import duckdb
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType


def get_s3_config():
    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
    if not bucket and os.path.exists("/var/run/secrets/kubernetes.io/serviceaccount/namespace"):
        with open("/var/run/secrets/kubernetes.io/serviceaccount/namespace") as f:
            bucket = f.read().strip()

    key_id = os.environ.get("AWS_ACCESS_KEY_ID")
    secret = os.environ.get("AWS_SECRET_ACCESS_KEY")
    token = os.environ.get("AWS_SESSION_TOKEN", "")
    endpoint = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")

    if not key_id or not secret:
        cfg = configparser.ConfigParser()
        cfg.read(os.path.expanduser("~/.aws/credentials"))
        if "default" in cfg:
            key_id = cfg["default"].get("aws_access_key_id", "")
            secret = cfg["default"].get("aws_secret_access_key", "")
            token = cfg["default"].get("aws_session_token", "")

    return bucket, key_id, secret, token, endpoint


def main():
    bucket, key_id, secret, token, s3_endpoint = get_s3_config()

    # Benchmark 1 : DuckDB S3 CSV brut vs DuckDB S3 Parquet Silver
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE OR REPLACE SECRET s3_bench (
            TYPE s3,
            KEY_ID '{key_id}',
            SECRET '{secret}',
            SESSION_TOKEN '{token}',
            ENDPOINT '{s3_endpoint}',
            URL_STYLE 'path'
        );
    """)

    t0 = time.perf_counter()
    con.execute(f"""
        SELECT sta_nm_dpt, adm_lb_nom, count(*)
        FROM read_csv('s3://{bucket}/bronze/only5g-dept-75-91.csv', delim=';', header=true, encoding='latin-1')
        WHERE sta_nm_dpt = '075' AND statut = 'Techniquement opérationnel'
        GROUP BY ALL
    """).fetchall()
    t_duck_csv = time.perf_counter() - t0

    t0 = time.perf_counter()
    con.execute(f"""
        SELECT sta_nm_dpt, adm_lb_nom, count(*)
        FROM read_parquet('s3://{bucket}/silver/emetteurs_5g.parquet/*.parquet')
        WHERE sta_nm_dpt = '075' AND statut = 'Techniquement opérationnel'
        GROUP BY ALL
    """).fetchall()
    t_duck_parquet = time.perf_counter() - t0

    # Benchmark 2 : PySpark inferSchema=True vs StructType explicite + Parquet Silver
    spark = (
        SparkSession.builder
        .appName("5g-benchmark")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.endpoint", s3_endpoint)
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "true")
        .config("spark.hadoop.fs.s3a.access.key", key_id)
        .config("spark.hadoop.fs.s3a.secret.key", secret)
        .config("spark.hadoop.fs.s3a.session.token", token)
        .config("spark.hadoop.fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    bronze_uri = f"s3a://{bucket}/bronze/only5g-dept-75-91.csv"
    t0 = time.perf_counter()
    spark.read.option("header", "true").option("sep", ";").option("inferSchema", "true").csv(bronze_uri).count()
    t_spark_infer = time.perf_counter() - t0

    cols = [
        "id", "adm_lb_nom", "sup_id", "emr_lb_systeme", "emr_dt", "sta_nm_dpt",
        "code_insee", "generation", "date_maj", "sta_nm_anfr", "nat_id", "sup_nm_haut",
        "tpo_id", "adr_lb_lieu", "adr_lb_add1", "adr_lb_add2", "adr_lb_add3",
        "adr_nm_cp", "com_cd_insee", "coordonnees", "coord", "statut", "list_azimut"
    ]
    explicit_schema = StructType([StructField(c, StringType(), True) for c in cols])

    t0 = time.perf_counter()
    spark.read.option("header", "true").option("sep", ";").schema(explicit_schema).csv(bronze_uri).count()
    t_spark_explicit = time.perf_counter() - t0

    t0 = time.perf_counter()
    (
        spark.read.parquet(f"s3a://{bucket}/silver/emetteurs_5g.parquet")
        .filter((F.col("sta_nm_dpt") == "075") & (F.col("statut") == "Techniquement opérationnel"))
        .groupBy("sta_nm_dpt", "adm_lb_nom")
        .count()
        .collect()
    )
    t_spark_parquet = time.perf_counter() - t0
    spark.stop()

    print("\n=== RESULTATS DES BENCHMARKS (ONYXIA S3) ===", flush=True)
    print(f"1. DuckDB requête analytique sur CSV brut S3        : {t_duck_csv:.3f} s", flush=True)
    print(f"2. DuckDB requête analytique sur Parquet Silver S3  : {t_duck_parquet:.3f} s (gain x{t_duck_csv / max(t_duck_parquet, 1e-6):.1f})", flush=True)
    print(f"3. PySpark lecture CSV S3 avec inferSchema=True     : {t_spark_infer:.3f} s", flush=True)
    print(f"4. PySpark lecture CSV S3 avec StructType explicite : {t_spark_explicit:.3f} s (gain x{t_spark_infer / max(t_spark_explicit, 1e-6):.1f})", flush=True)
    print(f"5. PySpark requête analytique sur Parquet Silver S3 : {t_spark_parquet:.3f} s", flush=True)


if __name__ == "__main__":
    main()
