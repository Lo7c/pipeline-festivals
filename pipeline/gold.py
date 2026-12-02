from pyspark.sql import Window
from pyspark.sql import functions as F
from pipeline import config
import logging
journal = logging.getLogger("pipeline")

def lire(spark,nom):
    return spark.read.parquet(str(config.SILVER / nom))

def ecrire(df,nom):
    df.write.mode("overwrite").parquet(str(config.GOLD / nom))

def somme_si(statut, colonne):
    return F.sum(F.when(F.col("statut") == statut, F.col(colonne)).otherwise(0))

def compte_si(statut):
    return F.sum(F.when(F.col("statut") == statut, 1).otherwise(0))

COLONNES_INDICATEURS = ["nb_transactions","nb_ventes_validees", "billets_vendus", "ca_net",
                        "ca_en_attente","montant_rembourse","montant_annule",
                        "nb_annulations", "nb_remboursements"]

def indicateurs(ventes,*cles):
    """Agrégats communs, calculés par la ou les clés données."""
    return ventes.groupBy(*cles).agg(
        F.count("*").alias("nb_transactions"),
        compte_si("validée").alias("nb_ventes_validees"),
        somme_si("validée", "quantite").alias("billets_vendus"),
        somme_si("validée", "montant").alias("ca_net"),
        somme_si("en_attente", "montant").alias("ca_en_attente"),
        somme_si("remboursée", "montant").alias("montant_rembourse"),
        somme_si("annulée", "montant").alias("montant_annule"),
        compte_si("annulée").alias("nb_annulations"),
        compte_si("remboursée").alias("nb_remboursements"),
    )


def referentiel_evenements(evenements,lieux):
    return (
        evenements.join(lieux.select("id_lieu", "ville", "region"), "id_lieu", "left")
        .withColumn("ville", F.coalesce(F.col("ville"), F.lit("Lieu inconnu")))
        .withColumn("region", F.coalesce(F.col("region"), F.lit("Lieu inconnu")))
        .select("id_evenement", "nom_evenement", "categorie", "ville", "region",
                "date_debut", "date_fin", "capacite_max")
    )

def mettre_a_zero(df):
    """Un événement sans vente (E012) apparaît avec des 0 au lieu de valeurs vides."""
    for c in COLONNES_INDICATEURS:
        df = df.withColumn(c, F.coalesce(F.col(c), F.lit(0)))
    return df

def ca_par_evenement(par_evenement):
    return (
        par_evenement
        .withColumn("panier_moyen", F.round(F.col("ca_net") / F.col("nb_ventes_validees"), 2))
        .withColumn("taux_annulation", F.round(F.col("nb_annulations") / F.col("nb_transactions"), 4))
        .withColumn("taux_remboursement", F.round(F.col("nb_remboursements") / F.col("nb_transactions"), 4))
        .orderBy(F.desc("ca_net"))
    )


def taux_remplissage(par_evenement):
    return (
        par_evenement
        .select("id_evenement", "nom_evenement", "ville", "capacite_max", "billets_vendus")
        .withColumn("taux_remplissage", F.round(F.col("billets_vendus") / F.col("capacite_max"), 4))
        .withColumn("places_restantes", F.col("capacite_max") - F.col("billets_vendus"))
        .orderBy(F.desc("taux_remplissage"))
    )

def performances_ville_categorie(par_evenement):
    return (
        par_evenement.groupBy("ville", "region", "categorie").agg(
            F.count("*").alias("nb_evenements"),
            F.sum("capacite_max").alias("capacite_totale"),
            F.sum("billets_vendus").alias("billets_vendus"),
            F.sum("ca_net").alias("ca_net"),
        )
        .withColumn("ca_moyen_par_evenement", F.round(F.col("ca_net") / F.col("nb_evenements"), 2))
        .withColumn("taux_remplissage", F.round(F.col("billets_vendus") / F.col("capacite_totale"), 4))
        .orderBy(F.desc("ca_net"))
    )


def ventes_par_semaine(ventes):
    datees = (
        ventes.filter(F.col("date_vente").isNotNull())
        .withColumn("semaine", F.to_date(F.date_trunc("week", "date_vente")))   # lundi de la semaine
    )
    apres = datees.groupBy("semaine").agg(
        F.sum(F.col("vente_apres_evenement").cast("int")).alias("nb_ventes_apres_evenement")
    )
    cumul = Window.orderBy("semaine").rowsBetween(Window.unboundedPreceding, 0)
    return (
        indicateurs(datees, "semaine")
        .join(apres, "semaine")
        .withColumn("ca_cumule", F.sum("ca_net").over(cumul))
        .orderBy("semaine")
    )

def construire_gold(spark):
    ventes = lire(spark, "ventes_enrichies").cache()
    evts = referentiel_evenements(lire(spark, "evenements"), lire(spark, "lieux"))
    # On part du référentiel (jointure left) pour que E012, sans vente, apparaisse
    par_evenement = mettre_a_zero(
        evts.join(indicateurs(ventes, "id_evenement"), "id_evenement", "left")
    ).cache()

    tables = {
        "ca_par_evenement": ca_par_evenement(par_evenement),
        "taux_remplissage": taux_remplissage(par_evenement),
        "performances_ville_categorie": performances_ville_categorie(par_evenement),
        "ventes_par_semaine": ventes_par_semaine(ventes),
    }
    for nom, df in tables.items():
        ecrire(df, nom)
        journal.info(f"Gold : {nom} écrit")

