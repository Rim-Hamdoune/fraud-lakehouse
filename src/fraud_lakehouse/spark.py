"""Création de la session Spark du projet : Delta Lake + stockage MinIO (S3)."""

import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession

# src/fraud_lakehouse/spark.py → parents[2] = la racine du projet
RACINE_PROJET = Path(__file__).resolve().parents[2]
DOSSIER_JARS = RACINE_PROJET / "jars"


def creer_session_spark(nom_app: str = "fraud-lakehouse", memoire: str = "2g") -> SparkSession:
    """Démarre Spark en local avec Delta et l'accès à MinIO.

    Les JARs sont mis directement sur le classpath du driver (et non via spark.jars.packages) :
    en mode local, la distribution du SDK AWS (630 Mo) à l'executor perturbe le heartbeat.
    """
    load_dotenv(RACINE_PROJET / ".env")
    if not any(DOSSIER_JARS.glob("*.jar")):
        raise FileNotFoundError(
            f"Aucun JAR dans {DOSSIER_JARS}. Lancer d'abord : bash scripts/telecharger_jars.sh"
        )

    return (
        SparkSession.builder.master("local[2]")
        .appName(nom_app)
        .config("spark.driver.memory", memoire)
        .config("spark.driver.extraClassPath", f"{DOSSIER_JARS}/*")
        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        # MinIO via le connecteur S3A
        .config("spark.hadoop.fs.s3a.endpoint",
                os.environ.get("MINIO_ENDPOINT", "http://localhost:9000"))
        .config("spark.hadoop.fs.s3a.access.key", os.environ["MINIO_ROOT_USER"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["MINIO_ROOT_PASSWORD"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


def chemin_table(couche: str, table: str) -> str:
    """Chemin S3A d'une table du lakehouse, par exemple chemin_table("bronze", "transactions")."""
    return f"s3a://{os.environ['LAKEHOUSE_BUCKET']}/{couche}/{table}"