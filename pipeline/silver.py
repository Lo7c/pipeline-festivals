from pyspark.sql import functions as F
from pipeline import config
from pyspark.sql import Window
import logging
journal = logging.getLogger("pipeline")

def nettoyer_texte(df,colonnes):
    """Supprimer les espaces en début et fin; une chaine vide devient null."""
    for c in colonnes:
        valeur = F.trim(F.col(c))
        df = df.withColumn(c, F.when(valeur == "", None).otherwise(valeur))
    return df

def convertir_date(colonnes):
    """Convertit les 3 formats de date reçus en vraie date; un forma inconnu donne null"""
    c = F.col(colonnes)
    return (
        F.when(c.rlike(r"^\d{4}-\d{2}-\d{2}$"), F.to_date(c, "yyyy-MM-dd"))
         .when(c.rlike(r"^\d{2}/\d{2}/\d{4}$"), F.to_date(c, "dd/MM/yyyy"))
         .when(c.rlike(r"^\d{4}/\d{2}/\d{2}$"), F.to_date(c, "yyyy/MM/dd"))
    ) 

def lire(spark,couche, nom):
    return spark.read.parquet(str(couche / nom))


def ecrire(df,nom):
    df.write.mode("overwrite").parquet(str(config.SILVER / nom))


def preparer_lieux(bronze):
    colonnes = config.COLONNES_ATTENDUES["lieux"]
    return (
        nettoyer_texte(bronze, colonnes)
        .dropDuplicates(colonnes)
        .filter(F.col("id_lieu").isNotNull())
        .withColumn("capacite_site", F.col("capacite_site").cast("int"))
    )


def preparer_evenements(bronze, lieux):
    colonnes = config.COLONNES_ATTENDUES["evenements"]
    df = (
        nettoyer_texte(bronze, colonnes)
        .dropDuplicates(colonnes)
        .filter(F.col("id_evenement").isNotNull())
        .withColumn("date_debut", convertir_date("date_debut"))
        .withColumn("date_fin", convertir_date("date_fin"))
        .withColumn("capacite_max", F.col("capacite_max").cast("int"))
    )
    lieux_connus = lieux.select("id_lieu").withColumn("lieu_connu", F.lit(True))
    return (
        df.join(F.broadcast(lieux_connus), "id_lieu", "left")
          .withColumn("lieu_connu", F.coalesce(F.col("lieu_connu"), F.lit(False)))
    )

def preparer_billetterie(bronze,evenements):
    colonnes = config.COLONNES_ATTENDUES["billetterie"]
    df = nettoyer_texte(bronze,colonnes)

    fenetre = Window.partitionBy(*colonnes).orderBy("_date_ingestion")
    df = df.withColumn("rang_doublon", F.row_number().over(fenetre))
    df = (
        df.withColumn("date_vente_d", convertir_date("date_vente"))
        .withColumn("prix_num", F.col("prix_unitaire").cast("decimal(10,2)"))
        .withColumn("quantite_num", F.col("quantite").cast("int"))
        .withColumn("statut_net", F.when (F.col("statut").isin(config.STATUTS_RECONNUS),
        F.col("statut")).otherwise(F.lit("inconnu")))
    )

    grille = (
        df.filter(F.col("prix_num")>0)
        .groupBy("categorie_billet")
        .agg(F.countDistinct("prix_num").alias("nb_prix"), F.min("prix_num").alias("prix_grille"))
        .filter(F.col("nb_prix") == 1)
        .select("categorie_billet", "prix_grille")
    )
    df = (
        df.join(F.broadcast(grille), "categorie_billet", "left")
          .withColumn("prix_impute", F.col("prix_unitaire").isNull() & F.col("prix_grille").isNotNull())
          .withColumn("prix_num", F.coalesce(F.col("prix_num"), F.col("prix_grille")))
    )
    fins = evenements.select("id_evenement", F.col("date_fin").alias("date_fin_evt"))
    df = df.join(F.broadcast(fins), "id_evenement", "left")
    df = df.withColumn(
        "motif_rejet",
        F.when(F.col("rang_doublon") > 1, F.lit("doublon exact"))
        .when(F.col("id_vente").isNull(), F.lit("identifiant de vente manquant"))
        .when(F.col("date_fin_evt").isNull(), F.lit("événement inconnu du référentiel"))
        .when(F.col("quantite_num").isNull(), F.lit("quantité manquante ou invalide"))
        .when(F.col("quantite_num") <= 0, F.lit("quantité nulle ou négative"))
        .when(F.col("prix_num").isNull(), F.lit("prix manquant non déductible"))
        .when(F.col("prix_num") < 0, F.lit("prix négatif"))  
    ).cache()

    billetterie = df.filter(F.col("motif_rejet").isNull()).select(
        "id_vente", "id_evenement", F.col("date_vente_d").alias("date_vente"),
        F.col("date_vente").alias("date_vente_source"),"categorie_billet",
        F.col("prix_num").alias("prix_unitaire"),F.col("quantite_num").alias("quantite"),
        (F.col("prix_num") * F.col("quantite_num")).cast("decimal(12,2)").alias("montant"),"canal_vente",
        F.col("statut_net").alias("statut"),
        F.col("statut").alias("statut_source"),"prix_impute",
        F.col("date_vente_d").isNull().alias("date_manquante"),
        F.coalesce(F.col("date_vente_d") > F.col("date_fin_evt"), F.lit(False)).alias("vente_apres_evenement"),
        "_source", "_date_ingestion",
    )

    rejets = df.filter(F.col("motif_rejet").isNotNull()).select(*colonnes, "motif_rejet", "_source", "_date_ingestion")
    return billetterie, rejets

def enrichir_ventes(billetterie, evenements, lieux):
    evts = evenements.select(
        "id_evenement", "nom_evenement", F.col("categorie").alias("categorie_evenement"),
        "date_debut", "date_fin","id_lieu", "capacite_max",
    )
    sites = lieux.select("id_lieu","nom_lieu", "ville", "region")
    return (
        billetterie.drop("_source", "_date_ingestion")
        .join(F.broadcast(evts), "id_evenement","inner")
        .join(F.broadcast(sites), "id_lieu", "left")
        .withColumn("ville", F.coalesce(F.col("ville"), F.lit("Lieu inconnu")))
        .withColumn("region", F.coalesce(F.col("region"), F.lit("Lieu inconnu")))
    )


def transformer_silver(spark):
    lieux = preparer_lieux(lire(spark, config.BRONZE, "lieux"))
    ecrire(lieux, "lieux")

    evenements = preparer_evenements(lire(spark, config.BRONZE, "evenements"), lieux)
    ecrire(evenements, "evenements")

    billetterie, rejets = preparer_billetterie(lire(spark, config.BRONZE, "billetterie"), evenements)
    ecrire(billetterie, "billetterie")
    ecrire(rejets, "rejets")

    billetterie = lire(spark, config.SILVER, "billetterie")
    ecrire(enrichir_ventes(billetterie, evenements, lieux), "ventes_enrichies")
    journal.info("Silver : lieux, evenements, billetterie, rejets, ventes_enrichies écrits")