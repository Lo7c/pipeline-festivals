from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("ExplorationFestivals") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("Spark a démarré correctement")

billetterie = spark.read.csv("data/sources/billetterie.csv", header=True, inferSchema=True)
lieux = spark.read.csv("data/sources/lieux.csv", header=True, inferSchema=True)
evenements = spark.read.option("multiLine", True).json("data/sources/evenements.json")

def decouvrir(nom, df):
    print(f"--{nom}--")
    df.show(5)
    df.printSchema()
    print(f"Nombre de lignes : {df.count()}")

decouvrir("billetterie", billetterie)
decouvrir("lieux", lieux)
decouvrir("evenements", evenements)

print("-- a) valeurs distints --")
for c in ["statut", "categorie_billet","canal_vente"]:
    billetterie.groupBy(c).count().orderBy("count", ascending=False).show(truncate=False)

print("-- b) Valeurs manquantes par colonne --")
for c in billetterie.columns:
    print(f"{c} : {billetterie.filter(col(c).isNull()).count()}")

print("-- c) Doublons --")
print(f'Lignes: {billetterie.count()}')
print(f"Lignes après suppression des doublons exacts: {billetterie.dropDuplicates().count()}")
ids_en_double = billetterie.groupBy("id_vente").count().filter(col("count")>1)
print(f"id_vente présents pljsieurs fois : {ids_en_double.count()}")
ids_en_double.show()

print("-- d) Valeurs aberrantes --")
quantites = billetterie.filter(col("quantite") <= 0)
print(f"Quantités <= 0 : {quantites.count()}")
quantites.show()
prix = billetterie.filter(col("prix_unitaire") < 0)
print(f"Prix négatifs : {prix.count()}")
prix.show()

print("-- e) Dates hors format AAAA-MM-JJ --")
billetterie.filter(~col("date_vente").rlike(r"^\d{4}-\d{2}-\d{2}$")).select("date_vente").show(10)

print("-- f) Références inexistantes --")
ventes_orphelines = billetterie.join(evenements, "id_evenement", "left_anti")
print(f"Ventes dont l'événement n'existe pas : {ventes_orphelines.count()}")
ventes_orphelines.groupBy("id_evenement").count().show()

evenements_orphelins = evenements.join(lieux, "id_lieu", "left_anti")
print(f"Événements dont le lieu n'existe pas : {evenements_orphelins.count()}")
evenements_orphelins.select("id_evenement", "nom_evenement", "id_lieu").show(truncate=False)