#!/usr/bin/env bash
# Télécharge les JARs nécessaires à Spark (Delta + accès S3/MinIO) dans le dossier jars/.
# Les versions doivent rester alignées avec pyspark 4.1.0 (Hadoop 3.4.2, Scala 2.13).
set -euo pipefail

RACINE="$(cd "$(dirname "$0")/.." && pwd)"
DOSSIER="$RACINE/jars"
MAVEN="https://repo1.maven.org/maven2"
mkdir -p "$DOSSIER"

JARS=(
  "io/delta/delta-spark_4.1_2.13/4.1.0"
  "io/delta/delta-storage/4.1.0"
  "io/unitycatalog/unitycatalog-client/0.4.0"
  "org/apache/hadoop/hadoop-aws/3.4.2"
  "software/amazon/awssdk/bundle/2.29.52"
  "software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.2.1"
  "org/wildfly/openssl/wildfly-openssl/2.1.4.Final"
)

for chemin in "${JARS[@]}"; do
  version="$(basename "$chemin")"
  artefact="$(basename "$(dirname "$chemin")")"
  fichier="$artefact-$version.jar"
  if [ -f "$DOSSIER/$fichier" ]; then
    echo "déjà présent : $fichier"
  else
    echo "téléchargement : $fichier"
    curl -fL --progress-bar -o "$DOSSIER/$fichier" "$MAVEN/$chemin/$fichier"
  fi
done
echo "JARs prêts dans $DOSSIER"