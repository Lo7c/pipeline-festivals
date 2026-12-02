from pyspark.sql import functions as F 
from pipeline import config
import logging
journal = logging.getLogger("pipeline")

def lire_source(spark, nom):
    """Lit une source en gardant toutes les valeurs en texte"""
    fichier = config.FICHIERS_SOURCES[nom]
    chemin = str(config.SOURCES / fichier)
    if fichier.endswith(".csv"):
        return spark.read.csv(chemin, header=True, inferSchema=False)
    return spark.read.option("multiLine", True).option("primitivesAsString", True).json(chemin)


def controler_schema(df,nom):
    """Arrête l'ingestion si une colonne attendue manque."""
    attendues = config.COLONNES_ATTENDUES[nom]
    manquantes = [c for c in attendues if c not in df.columns]
    if manquantes:
        raise ValueError(f"{nom}: colonnes manquantes {manquantes}")
    return df.select(attendues)

def ajouter_metadonnes(df,nom):
    """Ajoute la traçabilité: d'où vient la ligne et quand elle a été ingérée."""
    return (
        df.withColumn("_source", F.lit(config.FICHIERS_SOURCES[nom])).withColumn("_date_ingestion", F.current_timestamp())
    )

def ingerer_bronze(spark):
    for nom in config.FICHIERS_SOURCES:
        df = lire_source(spark,nom)
        df = controler_schema(df,nom)
        df = ajouter_metadonnes(df,nom)
        chemin = str(config.BRONZE / nom)
        df.write.mode("overwrite").parquet(chemin)
        journal.info(f"Bronze: {nom} -> {chemin}")