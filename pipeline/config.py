from pathlib import Path

RACINE = Path(__file__).resolve().parent.parent
DATA = RACINE / "data"
SOURCES = DATA / "sources"
BRONZE = DATA / "bronze"
SILVER = DATA / "silver"
GOLD = DATA / "gold"
LOGS = RACINE / "logs"
QUALITE = DATA / "qualite"

FICHIERS_SOURCES = {
    "billetterie": "billetterie.csv",
    "evenements": "evenements.json",
    "lieux": "lieux.csv"
}

COLONNES_ATTENDUES = {
    "billetterie": ["id_vente", "id_evenement", "date_vente", "categorie_billet",
                    "prix_unitaire", "quantite", "canal_vente", "statut"],
    "evenements": ["id_evenement", "nom_evenement", "categorie", "date_debut",
                   "date_fin", "id_lieu", "capacite_max"],
    "lieux": ["id_lieu", "nom_lieu", "ville", "region", "capacite_site"],
}

STATUTS_RECONNUS = ["validée", "annulée", "remboursée", "en_attente"]