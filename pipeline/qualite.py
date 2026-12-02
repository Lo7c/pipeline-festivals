import json
import logging

from pyspark.sql import functions as F
from pipeline import config

journal = logging.getLogger("pipeline")

class ErreurQualite(Exception):
    """Un contrôle bloquant a échoué : le pipeline doit s'arrêter"""

class RapportQualite:
    def __init__(self):
        self.controles = []
    
    def verifier(self, etape, controle, valeur, ok, bloquant=True):
        statut= "OK" if ok else ("ERREUR" if bloquant else "ALERTE")
        self.controles.append({"etape": etape, "controle": controle, "valeur": str(valeur), "statut": statut})
        message = f"[{etape}] {statut} - {controle}: {valeur}"
        if ok:
            journal.info(message)
        elif bloquant:
            journal.error(message)
            raise ErreurQualite(message)
        else:
            journal.warning(message)

    def enregistrer(self, id_execution):
        config.QUALITE.mkdir(parents=True, exist_ok=True)
        with open(config.QUALITE / f"rapport_{id_execution}.json", "w", encoding="utf-8") as f:
            json.dump(self.controles, f, ensure_ascii=False, indent=2)
        journal.info(f"Rapport qualité : data/qualite/rapport_{id_execution}.json")


def lire(spark, couche, nom):
    return spark.read.parquet(str(couche / nom))

def compter_lignes_source(nom):
    """Compte les lignes du fichier source SANS Spark (contrôle indépendant)."""
    chemin = config.SOURCES / config.FICHIERS_SOURCES[nom]
    if chemin.suffix == ".json":
        return len(json.loads(chemin.read_text(encoding="utf-8")))
    with open(chemin, encoding="utf-8-sig") as f:
        return sum(1 for ligne in f if ligne.strip()) - 1



def controler_bronze(spark, rapport):
    for nom in config.FICHIERS_SOURCES:
        nb_bronze = lire(spark, config.BRONZE, nom).count()
        nb_source = compter_lignes_source(nom)
        rapport.verifier("bronze", f"{nom} : lignes Bronze = lignes du fichier",
                         f"{nb_bronze} / {nb_source}", nb_bronze == nb_source)




def controler_silver(spark, rapport):
    nb_bronze = lire(spark, config.BRONZE, "billetterie").count()
    silver = lire(spark, config.SILVER, "billetterie")
    rejets = lire(spark, config.SILVER, "rejets")
    nb_silver, nb_rejets = silver.count(), rejets.count()

    rapport.verifier("silver", "billetterie : Bronze = Silver + rejets",
                     f"{nb_bronze} = {nb_silver} + {nb_rejets}", nb_bronze == nb_silver + nb_rejets)
    doublons = silver.groupBy("id_vente").count().filter(F.col("count") > 1).count()
    rapport.verifier("silver", "id_vente unique", doublons, doublons == 0)
    invalides = silver.filter((F.col("quantite") <= 0) | (F.col("prix_unitaire") < 0)
                              | F.col("montant").isNull()).count()
    rapport.verifier("silver", "quantité > 0, prix >= 0, montant renseigné", invalides, invalides == 0)
    orphelines = silver.join(lire(spark, config.SILVER, "evenements"), "id_evenement", "left_anti").count()
    rapport.verifier("silver", "toutes les ventes ont un événement connu", orphelines, orphelines == 0)
    nb_enrichies = lire(spark, config.SILVER, "ventes_enrichies").count()
    rapport.verifier("silver", "ventes_enrichies : aucune vente perdue ni dupliquée",
                     f"{nb_enrichies} / {nb_silver}", nb_enrichies == nb_silver)

    for colonne, libelle in [("vente_apres_evenement", "ventes datées après la fin de l'événement"),
                             ("date_manquante", "ventes sans date"),
                             ("prix_impute", "prix déduits de la grille tarifaire")]:
        n = silver.filter(F.col(colonne)).count()
        rapport.verifier("silver", libelle, n, n == 0, bloquant=False)
    sans_lieu = lire(spark, config.SILVER, "evenements").filter(~F.col("lieu_connu")).count()
    rapport.verifier("silver", "événements dont le lieu est inconnu", sans_lieu, sans_lieu == 0, bloquant=False)

    for ligne in rejets.groupBy("motif_rejet").count().collect():
        journal.info(f"[silver] rejets - {ligne['motif_rejet']} : {ligne['count']}")




def controler_gold(spark, rapport):
    silver = lire(spark, config.SILVER, "billetterie")
    validees = silver.filter(F.col("statut") == "validée")
    ca_reference = validees.agg(F.sum("montant")).first()[0]

    for nom in ["ca_par_evenement", "performances_ville_categorie"]:
        total = lire(spark, config.GOLD, nom).agg(F.sum("ca_net")).first()[0]
        rapport.verifier("gold", f"{nom} : somme du CA = CA Silver",
                         f"{total} / {ca_reference}", total == ca_reference)
    ca_sans_date = validees.filter(F.col("date_vente").isNull()).agg(F.sum("montant")).first()[0] or 0
    ca_semaines = lire(spark, config.GOLD, "ventes_par_semaine").agg(F.sum("ca_net")).first()[0]
    rapport.verifier("gold", "ventes_par_semaine : CA daté + CA sans date = CA Silver",
                     f"{ca_semaines} + {ca_sans_date} / {ca_reference}", ca_semaines + ca_sans_date == ca_reference)

    nb_evenements = lire(spark, config.SILVER, "evenements").count()
    nb_lignes = lire(spark, config.GOLD, "ca_par_evenement").count()
    rapport.verifier("gold", "une ligne par événement", f"{nb_lignes} / {nb_evenements}", nb_lignes == nb_evenements)
    hors_bornes = lire(spark, config.GOLD, "taux_remplissage").filter(
        (F.col("taux_remplissage") < 0) | (F.col("taux_remplissage") > 1)).count()
    rapport.verifier("gold", "taux de remplissage entre 0 et 1", hors_bornes, hors_bornes == 0, bloquant=False)