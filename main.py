import argparse
import logging
import sys
import time
from datetime import datetime

from pyspark.sql import SparkSession

from pipeline import config
from pipeline.bronze import ingerer_bronze
from pipeline.silver import transformer_silver
from pipeline.gold import construire_gold
from pipeline.qualite import (RapportQualite, ErreurQualite,
                              controler_bronze, controler_silver, controler_gold)

ETAPES = {
    "bronze": (ingerer_bronze, controler_bronze),
    "silver": (transformer_silver, controler_silver),
    "gold": (construire_gold, controler_gold),
}


def creer_spark():
    spark = (
        SparkSession.builder
        .appName("PipelineFestivals")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def configurer_journal(id_execution):
    """Messages affichés dans le terminal ET enregistrés dans logs/."""
    config.LOGS.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)-7s | %(message)s",
        handlers=[logging.StreamHandler(),
                  logging.FileHandler(config.LOGS / f"pipeline_{id_execution}.log", encoding="utf-8")],
        force=True,
    )


def main():
    parser = argparse.ArgumentParser(description="Pipeline Medallion des festivals")
    parser.add_argument("--etape", choices=["bronze", "silver", "gold", "tout"], default="tout")
    etapes = list(ETAPES) if parser.parse_args().etape == "tout" else [parser.parse_args().etape]

    id_execution = datetime.now().strftime("%Y%m%d_%H%M%S")
    configurer_journal(id_execution)
    journal = logging.getLogger("pipeline")
    rapport = RapportQualite()
    spark, code = None, 0

    try:
        spark = creer_spark()
        for nom in etapes:
            debut = time.time()
            journal.info(f"-- Étape {nom} --")
            traitement, controle = ETAPES[nom]
            traitement(spark)
            controle(spark, rapport)
            journal.info(f"Étape {nom} terminée en {time.time() - debut:.1f} s")
        journal.info("Pipeline terminé avec succès")
    except ErreurQualite:
        journal.error("Pipeline arrêté : un contrôle qualité bloquant a échoué")
        code = 2
    except Exception:
        journal.exception("Pipeline arrêté : erreur inattendue")   #
        code = 1
    finally:
        rapport.enregistrer(id_execution)   
        if spark is not None:
            spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main())