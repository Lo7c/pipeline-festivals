# Pipeline de données des festivals

Loïc Olivier

Pipeline PySpark en architecture Medallion(Bronze / Silver / Gold) qui intègre la billetterie, le référentiel des évènements et le référentiel des lieux, afin de produire des indicateurs pour la direction.

## Architecture

![Architecture](conception/architecture.png)

### Sources

| Source | Format | Volume | Rôle | Problèmes constatés |
|---|---|---|---|---|
| billetterie.csv | CSV | 6 010 lignes, 8 colonnes | ventes de billets | 10 doublons exacts, 3 ventes sans identifiant, 3 formats de date et 8 dates vides, 12 prix vides et 6 négatifs, 8 quantités vides et 10 ≤ 0, statut inconnu (6), 12 ventes sur un événement inexistant (E999), environ 25 % de ventes datées après la fin de leur événement |
| evenements.json | JSON sur plusieurs lignes | 13 événements, 7 colonnes | référentiel des événements | E013 rattaché à un lieu inexistant (L999), E012 sans aucune vente |
| lieux.csv | CSV | 7 lieux, 5 colonnes | référentiel des lieux | aucun |

### Rôle des couches

| Couche | Rôle | Tables |
|---|---|---|
| Bronze | Conserver les données telles que reçues, sans règle métier, avec la provenance et la date d'ingestion. | billetterie, evenements, lieux |
| Silver | Typer, harmoniser, dédoublonner, contrôler les références et rapprocher les 3 sources. Les lignes inutilisables sont isolées dans une table de rejets, avec leur motif. | lieux, evenements, billetterie, ventes_enrichies, rejets |
| Gold | Calculer les indicateurs demandés par la direction. | ca_par_evenement, taux_remplissage, performances_ville_categorie, ventes_par_semaine |

### Étapes et dépendances

Bronze → Silver → Gold. En Silver, l'ordre est imposé par les références : les lieux d'abord, puis les événements (contrôlés par rapport aux lieux), puis la billetterie (contrôlée par rapport aux événements), puis le rapprochement des trois.

### Choix techniques

- **Parquet pour toutes les couches** : format en colonnes, compressé, qui conserve le schéma. Il est adapté aux traitements analytiques, car Spark ne lit que les colonnes utiles.
- **Bronze lu entièrement en texte** : à l'exploration, `inferSchema` transforme les valeurs (un prix vide devient `null`, et une colonne avec des formats mélangés reste en texte). En Bronze, on garde donc chaque valeur exactement comme reçue. Le typage est fait en Silver.
- **Pas de suppression silencieuse** : une ligne écartée en Silver va dans la table `rejets` avec son motif. On peut ainsi vérifier que Bronze = Silver + rejets.
- **Un module par couche** (`bronze.py`, `silver.py`, `gold.py`). Chaque étape relit la couche précédente sur disque : on peut relancer une étape seule, par exemple après un échec.
- **Écriture en mode `overwrite`** : relancer le pipeline donne toujours le même résultat.

## Installation

Prérequis : Python 3.10 ou plus récent, Java 17.

```bash
pip install -r requirements.txt
```

## Exécution

Depuis le dossier `pipeline_festivals` :

```bash
python3 main.py                  # pipeline complet : Bronze -> Silver -> Gold
python3 main.py --etape silver   # une seule étape (bronze, silver ou gold)
```

Chaque étape relit la couche précédente sur disque, on peut donc relancer une étape seule (reprise après échec).
Code de sortie : 0 = succès, 1 = erreur d'exécution, 2 = contrôle qualité bloquant en échec.

Chaque exécution produit un journal dans `logs/` et un rapport des contrôles dans `data/qualite/`.

## Organisation du projet

```
pipeline_festivals/
├── main.py                 # point d'entrée : enchaîne les étapes et leurs contrôles
├── exploration.py          # exploration initiale des sources (Partie A)
├── requirements.txt
├── pipeline/
│   ├── config.py           # chemins, colonnes attendues, statuts
│   ├── bronze.py           # ingestion
│   ├── silver.py           # nettoyage, rejets, rapprochement
│   ├── gold.py             # indicateurs
│   └── qualite.py          # contrôles qualité et rapport
├── conception/architecture.png
├── data/
│   ├── sources/            # fichiers reçus
│   ├── bronze/  silver/  gold/   # couches (Parquet)
│   └── qualite/            # rapports de contrôle (JSON)
├── logs/                   # journaux d'exécution
├── README.md
└── SYNTHESE.md             # résultats et observations métier
```

## Ingestion (Bronze)

Les CSV sont lus avec `inferSchema=False` et le JSON avec `multiLine` et `primitivesAsString` : toutes les valeurs restent en texte, telles que reçues. Le schéma est contrôlé : l'ingestion s'arrête si une colonne attendue manque. Chaque ligne reçoit deux métadonnées : `_source` (fichier d'origine) et `_date_ingestion`.

## Règles de nettoyage (Silver)

Principe : une ligne n'est rejetée que si elle ne peut pas être utilisée de façon fiable. Les lignes rejetées sont conservées dans `silver/rejets` avec leur motif. Les anomalies qui ne remettent pas en cause la vente sont conservées et signalées par une colonne booléenne.

Harmonisation : espaces supprimés, chaînes vides remplacées par `null`, dates converties depuis 3 formats (`AAAA-MM-JJ`, `JJ/MM/AAAA` lu au format français, `AAAA/MM/JJ`), prix en `decimal(10,2)` (type exact pour l'argent), quantités et capacités en entiers.

| Anomalie | Lignes | Traitement | Justification |
|---|---|---|---|
| Doublon exact | 10 | copie rejetée | la même vente comptée deux fois gonflerait le CA |
| `id_vente` manquant | 3 | rejet | vente impossible à tracer ou à dédoublonner |
| Événement inexistant (E999) | 12 | rejet | impossible de la rattacher à un événement, une ville ou une capacité |
| Quantité vide | 8 | rejet | inventer un nombre de billets fausserait le CA et le remplissage |
| Quantité 0 ou négative | 10 | rejet | ce n'est pas une vente ; les retours passent par le statut « remboursée » |
| Prix négatif (-12,50 €) | 6 | rejet | aucun tarif ne correspond, et la vente est « validée » |
| Prix vide en VIP / Pass journée | 5 | prix déduit (75 € / 48 €), `prix_impute = true` | ces catégories ont un prix unique : la valeur est certaine |
| Prix vide en Standard / Réduit | 7 | rejet | plusieurs prix possibles : en choisir un serait inventer |
| Date vide | 8 | conservée, `date_manquante = true` | vente réelle : comptée dans le CA, exclue de l'analyse par semaine |
| Date après la fin de l'événement | 1 497 (25 %) | conservée, `vente_apres_evenement = true` | les dates sont réparties d'avril à septembre pour tous les événements : l'anomalie porte sur la date, pas sur la vente. Supprimer ces lignes retirerait plus de 50 % des ventes des événements de juin et 0 % de ceux de septembre, ce qui fausserait la comparaison |
| Statut `en_cours_inconnu` | 6 | remplacé par `inconnu` | conservé pour la traçabilité, exclu de tous les montants |
| E013 rattaché au lieu L999 inexistant | 1 événement | conservé, `lieu_connu = false`, ville « Lieu inconnu » | ses ventes sont réelles ; seule la localisation manque |

Volumes : Bronze 6 010 ventes = Silver 5 954 + 56 rejets.

`ventes_enrichies` rapproche billetterie, événements (jointure interne) et lieux (jointure externe, pour garder les ventes de E013).

## Indicateurs (Gold)

| Notion | Règle |
|---|---|
| CA net | somme des montants (prix × quantité) des ventes **validées** |
| Remboursées / annulées / en attente | exclues du CA, publiées à part (`montant_rembourse`, `montant_annule`, `ca_en_attente`) |
| Billets vendus | somme des quantités des ventes validées |
| Taux de remplissage | billets vendus / `capacite_max` de l'événement (la jauge fixée pour l'événement ; un billet annulé ou remboursé ne correspond à aucune présence) |

Tables : `ca_par_evenement`, `taux_remplissage`, `performances_ville_categorie`, `ventes_par_semaine`. Les tables par événement partent du référentiel : E012, sans vente, apparaît avec des 0.

## Contrôles qualité et exploitation

| Étape | Contrôle | Type |
|---|---|---|
| Bronze | lignes en Bronze = lignes du fichier (comptées sans Spark) | bloquant |
| Silver | Bronze = Silver + rejets | bloquant |
| Silver | `id_vente` unique ; quantité > 0, prix ≥ 0, montant renseigné | bloquant |
| Silver | chaque vente a un événement connu ; le rapprochement ne perd ni ne duplique aucune vente | bloquant |
| Silver | ventes après l'événement, sans date, prix déduits, événement sans lieu | alerte |
| Gold | somme du CA par événement, par ville et catégorie, par semaine (+ CA sans date) = CA de Silver | bloquant |
| Gold | une ligne par événement ; taux de remplissage entre 0 et 1 | bloquant / alerte |

Un contrôle bloquant en échec arrête le pipeline : les couches suivantes ne sont pas produites à partir de données fausses. Le rapport JSON est écrit même en cas d'échec.

### Automatisation en production

- **Sources** : déposées automatiquement (SFTP, stockage objet) ou lues directement depuis les API des systèmes.
- **Historique** : Bronze écrit en `append`, partitionné par date d'ingestion, pour conserver chaque livraison.
- **Orchestration avec Apache Airflow** : le pipeline devient un DAG `bronze >> silver >> gold`. Airflow le lance chaque nuit, ou à l'arrivée d'un fichier grâce à un sensor. Il respecte l'ordre des étapes, relance une tâche en échec et envoie une alerte. Chaque tâche exécute `python3 main.py --etape ...` ; un code de sortie différent de 0 marque la tâche en échec et bloque les suivantes.
- **Supervision** : suivre dans le temps les volumes, les rejets par motif et la durée des étapes, à partir des rapports de `data/qualite/`.

## Résultats

Voir [SYNTHESE.md](SYNTHESE.md).