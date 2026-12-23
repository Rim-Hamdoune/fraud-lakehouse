"""Fixtures partagées par tous les tests.

pytest charge ce fichier automatiquement : les fixtures définies ici sont
disponibles dans tous les fichiers de test, sans import.
"""

import pytest
from pyspark.sql import SparkSession

from fraud_lakehouse.spark import DOSSIER_JARS


@pytest.fixture(scope="session")
def spark():
    """Session Spark locale avec Delta, sans MinIO, créée une seule fois pour tous les tests.

    Pas de creer_session_spark ici : elle a besoin de .env et de MinIO, alors que les tests
    doivent tourner même quand Docker est arrêté.
    """
    if not any(DOSSIER_JARS.glob("*.jar")):
        pytest.skip("JARs absents : lancer d'abord bash scripts/telecharger_jars.sh")

    session = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        # Les JARs (Delta, hadoop-aws…) directement sur le classpath, comme dans le pipeline
        .config("spark.driver.extraClassPath", f"{DOSSIER_JARS}/*")
        # Delta Lake
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )
    yield session      # avant : préparation ; le test s'exécute ici
    session.stop()     # après : nettoyage, une fois tous les tests terminés