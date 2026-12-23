"""Tests de la couche bronze, sur un petit CSV, sans MinIO."""

import pytest
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from fraud_lakehouse.bronze import (
    SCHEMA_PAYSIM,
    ajouter_metadonnees,
    charger_bronze,
    lire_csv_paysim,
)

# Un petit CSV au format PaySim : la ligne de titres, puis 3 transactions
ENTETE = ("step,type,amount,nameOrig,oldbalanceOrg,newbalanceOrig,"
          "nameDest,oldbalanceDest,newbalanceDest,isFraud,isFlaggedFraud")
LIGNES = [
    "1,PAYMENT,9839.64,C1231006815,170136.0,160296.36,M1979787155,0.0,0.0,0,0",
    "1,TRANSFER,181.0,C1305486145,181.0,0.0,C553264065,0.0,0.0,1,0",
    "2,CASH_OUT,0.0,C840083671,0.0,0.0,C38997010,21182.0,0.0,1,0",
]


@pytest.fixture
def csv_exemple(tmp_path):
    """Écrit le petit CSV dans un dossier temporaire et renvoie son chemin."""
    chemin = tmp_path / "paysim_exemple.csv"
    chemin.write_text("\n".join([ENTETE, *LIGNES]) + "\n")
    return chemin


def test_lecture_applique_le_schema(spark, csv_exemple):
    df = lire_csv_paysim(spark, csv_exemple)
    assert df.schema == SCHEMA_PAYSIM
    assert df.count() == 3


def test_metadonnees_ajoutees(spark, csv_exemple):
    df = ajouter_metadonnees(lire_csv_paysim(spark, csv_exemple))
    assert df.columns[-2:] == ["_date_ingestion", "_fichier_source"]
    tracabilite = df.select("_date_ingestion", "_fichier_source").distinct().collect()
    assert len(tracabilite) == 1                       # un seul chargement, un seul fichier
    assert tracabilite[0]["_fichier_source"].endswith("paysim_exemple.csv")


def test_valeur_mal_formee_devient_null(spark, tmp_path):
    chemin = tmp_path / "mal_forme.csv"
    chemin.write_text(ENTETE + "\n" + "1,PAYMENT,abc,C1,0.0,0.0,M1,0.0,0.0,0,0\n")
    df = lire_csv_paysim(spark, chemin)
    assert df.count() == 1                                     # la ligne n'est pas rejetée…
    assert df.filter(F.col("amount").isNull()).count() == 1    # … mais "abc" devient null


def test_chargement_idempotent(spark, csv_exemple, tmp_path):
    destination = str(tmp_path / "bronze")
    charger_bronze(spark, csv_exemple, destination)
    nb_lignes = charger_bronze(spark, csv_exemple, destination)        # 2e chargement
    assert nb_lignes == 3                                              # 3 lignes, pas 6
    assert DeltaTable.forPath(spark, destination).history().count() == 2   # 2 versions