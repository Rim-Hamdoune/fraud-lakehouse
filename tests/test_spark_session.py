"""Test de fumée : vérifie que PySpark démarre et calcule en local."""


def test_spark_compte_les_lignes(spark) -> None:
    df = spark.createDataFrame(
        [(1, "TRANSFER"), (2, "CASH_OUT"), (3, "PAYMENT")],
        ["id", "type"],
    )
    assert df.count() == 3