"""Couche bronze : copie fidèle du CSV PaySim, au format Delta, avec traçabilité."""

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from fraud_lakehouse.spark import RACINE_PROJET, chemin_table, creer_session_spark

CHEMIN_CSV = RACINE_PROJET / "data" / "raw" / "paysim.csv"

# Schéma explicite (identique à l'EDA) : évite inferSchema, qui relit tout le fichier et peut se tromper
SCHEMA_PAYSIM = T.StructType(
    [
        T.StructField("step", T.IntegerType()),
        T.StructField("type", T.StringType()),
        T.StructField("amount", T.DoubleType()),
        T.StructField("nameOrig", T.StringType()),
        T.StructField("oldbalanceOrg", T.DoubleType()),
        T.StructField("newbalanceOrig", T.DoubleType()),
        T.StructField("nameDest", T.StringType()),
        T.StructField("oldbalanceDest", T.DoubleType()),
        T.StructField("newbalanceDest", T.DoubleType()),
        T.StructField("isFraud", T.IntegerType()),
        T.StructField("isFlaggedFraud", T.IntegerType()),
    ]
)


def lire_csv_paysim(spark: SparkSession, chemin: Path) -> DataFrame:
    """Lit le CSV PaySim avec le schéma explicite, sans aucune transformation."""
    return spark.read.csv(str(chemin), header=True, schema=SCHEMA_PAYSIM)


def ajouter_metadonnees(df: DataFrame) -> DataFrame:
    """Ajoute les colonnes techniques de traçabilité : quand et d'où vient chaque ligne."""
    return df.withColumn("_date_ingestion", F.current_timestamp()).withColumn(
        "_fichier_source", F.col("_metadata.file_path")
    )


def charger_bronze(
    spark: SparkSession, chemin_csv: Path = CHEMIN_CSV, destination: str | None = None
) -> int:
    """Charge le CSV dans la table bronze (overwrite : idempotent). Renvoie le nombre de lignes.

    destination : chemin de la table ; par défaut, la table bronze du lakehouse dans MinIO.
    """
    destination = destination or chemin_table("bronze", "transactions")
    df = ajouter_metadonnees(lire_csv_paysim(spark, chemin_csv))
    df.write.format("delta").mode("overwrite").save(destination)
    return spark.read.format("delta").load(destination).count()


if __name__ == "__main__":
    spark = creer_session_spark("bronze")
    nb_lignes = charger_bronze(spark)
    print(f"Bronze : {nb_lignes:,} lignes écrites")
    spark.stop()
