"""Couche silver : données fiables (identifiant, contrôles de qualité, quarantaine, anomalies marquées)."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from functools import reduce
from operator import or_

# Les colonnes qui décrivent la transaction : elles définissent son identité.
# Exclues : isFraud et isFlaggedFraud (des jugements portés après coup) et les colonnes techniques (_...).
COLS_IDENTITE = [
    "step",
    "type",
    "amount",
    "nameOrig",
    "oldbalanceOrg",
    "newbalanceOrig",
    "nameDest",
    "oldbalanceDest",
    "newbalanceDest",
]


def ajouter_id_transaction(df: DataFrame) -> DataFrame:
    """Ajoute id_transaction : empreinte SHA-256 des colonnes d'identité (stable d'une exécution à l'autre)."""
    morceaux = [
        F.coalesce(F.col(c).cast("string"), F.lit("∅"))  # un null devient le marqueur ∅
        for c in COLS_IDENTITE
    ]
    return df.withColumn("id_transaction", F.sha2(F.concat_ws("||", *morceaux), 256))


def dedoublonner(df: DataFrame) -> DataFrame:
    """Garde une seule ligne par id_transaction (protection contre un fichier chargé deux fois)."""
    return df.dropDuplicates(["id_transaction"])


TYPES_ATTENDUS = ["CASH_IN", "CASH_OUT", "DEBIT", "PAYMENT", "TRANSFER"]

# Les colonnes qui ne doivent jamais être nulles (toutes les colonnes source)
COLS_OBLIGATOIRES = COLS_IDENTITE + ["isFraud", "isFlaggedFraud"]


# Une règle = un nom + une condition VRAIE quand la ligne viole la règle.
def regles() -> dict[str, Column]:
    return {
        "valeur_manquante": reduce(or_, [F.col(c).isNull() for c in COLS_OBLIGATOIRES]),
        "montant_negatif": F.col("amount") < 0,
        "type_inconnu": ~F.col("type").isin(TYPES_ATTENDUS),
        "isFraud_hors_0_1": ~F.col("isFraud").isin(0, 1),
        "isFlaggedFraud_hors_0_1": ~F.col("isFlaggedFraud").isin(0, 1),
        "step_hors_1_744": (F.col("step") < 1) | (F.col("step") > 744),
        "solde_negatif": (
            (F.col("oldbalanceOrg") < 0)
            | (F.col("newbalanceOrig") < 0)
            | (F.col("oldbalanceDest") < 0)
            | (F.col("newbalanceDest") < 0)
        ),
    }


def separer_valides_rejets(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Applique les règles de qualité. Renvoie (lignes valides, lignes rejetées avec leurs raisons)."""
    raisons = F.array_compact(
        F.array(*[F.when(condition, F.lit(nom)) for nom, condition in regles().items()])
    )
    df = df.withColumn("raisons_rejet", raisons)
    valides = df.filter(F.size("raisons_rejet") == 0).drop("raisons_rejet")
    rejets = df.filter(F.size("raisons_rejet") > 0)
    return valides, rejets


COLS_SOLDES_DEST = ["oldbalanceDest", "newbalanceDest"]


def traiter_soldes_commercants(df: DataFrame) -> DataFrame:
    """Soldes des commerçants (nameDest = M…) : 0 → null, car PaySim ne les connaît pas."""
    est_commercant = F.col("nameDest").startswith("M")
    for c in COLS_SOLDES_DEST:
        df = df.withColumn(
            c,
            F.when(est_commercant, F.lit(None).cast("double")).otherwise(F.col(c)),
        )
    return df


def marquer_solde_orig_coherent(df: DataFrame) -> DataFrame:
    """Ajoute solde_orig_coherent : 1 si le nouveau solde émetteur correspond à l'ancien et au montant.

    CASH_IN est un dépôt (le solde augmente) ; les autres types font sortir l'argent (il diminue).
    Les lignes ne sont pas supprimées : 90 % des soldes émetteurs sont incohérents dans PaySim (EDA, partie 8).
    """
    solde_attendu = F.when(
        F.col("type") == "CASH_IN",
        F.col("oldbalanceOrg") + F.col("amount"),  # dépôt : le solde augmente
    ).otherwise(
        F.col("oldbalanceOrg") - F.col("amount")  # sortie : le solde diminue
    )
    ecart = F.abs(solde_attendu - F.col("newbalanceOrig"))
    return df.withColumn("solde_orig_coherent", (ecart < 0.01).cast("int"))
