import configparser
import csv
import os
import duckdb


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
    bucket, key_id, secret, token, endpoint = get_s3_config()
    raw_file = "only5g-dept-75-91.csv"

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(f"""
        CREATE OR REPLACE SECRET s3_check (
            TYPE s3,
            KEY_ID '{key_id}',
            SECRET '{secret}',
            SESSION_TOKEN '{token}',
            ENDPOINT '{endpoint}',
            URL_STYLE 'path'
        );
    """)

    if not os.path.exists(raw_file):
        con.execute(f"COPY (SELECT * FROM read_blob('s3://{bucket}/bronze/{raw_file}')) TO '{raw_file}';")

    # 1. Calcul indépendant en Python pur sur le CSV brut (sans Spark ni dbt)
    raw_counts = {}
    quarantine_count = 0
    total_rows = 0

    with open(raw_file, mode="r", encoding="iso-8859-1", newline="") as f:
        reader = csv.DictReader(f, delimiter=";")
        for row in reader:
            total_rows += 1
            hauteur = float(row["sup_nm_haut"].replace(",", "."))
            if hauteur <= 0:
                quarantine_count += 1
                continue
            key = (row["sta_nm_dpt"].strip(), row["adm_lb_nom"].strip())
            if key not in raw_counts:
                raw_counts[key] = {"total": 0, "actifs": 0, "actifs_3500": 0}
            raw_counts[key]["total"] += 1
            if row["statut"].strip() == "Techniquement opérationnel":
                raw_counts[key]["actifs"] += 1
                if row["emr_lb_systeme"].strip() == "5G NR 3500":
                    raw_counts[key]["actifs_3500"] += 1

    # 2. Lecture de la table Gold produite sur S3
    gold_rows = con.execute(f"""
        SELECT departement, operateur, total_emetteurs, emetteurs_actifs, emetteurs_3500_actifs
        FROM read_parquet('s3://{bucket}/gold/gold_deploiement_operateur_dpt.parquet')
        ORDER BY departement, operateur
    """).fetchall()

    print(f"Lignes brutes lues : {total_rows} | Quarantaine (hauteur <= 0) : {quarantine_count}", flush=True)
    print(f"{'Dpt':<5} {'Opérateur':<18} {'Py Total':>8} {'Gold Tot':>8} {'Py Actifs':>9} {'Gold Act':>9} {'Py 3500':>8} {'Gold 3500':>9} {'Statut':>8}", flush=True)
    print("-" * 92, flush=True)

    all_match = True
    for dpt, op, g_tot, g_act, g_3500 in gold_rows:
        py = raw_counts[(dpt, op)]
        ok = (py["total"] == g_tot) and (py["actifs"] == g_act) and (py["actifs_3500"] == g_3500)
        all_match = all_match and ok
        print(f"{dpt:<5} {op:<18} {py['total']:>8} {g_tot:>8} {py['actifs']:>9} {g_act:>9} {py['actifs_3500']:>8} {g_3500:>9} {'OK' if ok else 'DIFF':>8}", flush=True)

    assert all_match, "Divergence détectée entre le calcul brut indépendant et la couche Gold !"
    print("\n[SUCCES] Concordance à 100 % entre le fichier brut et la couche Gold.", flush=True)


if __name__ == "__main__":
    main()
