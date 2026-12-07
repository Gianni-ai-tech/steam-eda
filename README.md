# Steam – Analyse du marché du jeu vidéo avec Databricks et PySpark (Jedha CDSD, bloc 2)

Analyse exploratoire de 55 690 jeux Steam pour Ubisoft : éditeurs, notes, sorties par année, prix et promotions, langues, restrictions d'âge, genres, plateformes, et facteurs associés au succès.

## Version Databricks (livrable principal)
Dossier `databricks/` :
- `steam_databricks.html` : export HTML du notebook Databricks avec toutes ses sorties et ses **visualisations Databricks natives** (12 graphiques créés avec l'outil de visualisation de `display()`). S'ouvre dans un navigateur.
- `steam_databricks.ipynb` : le même notebook exporté de Databricks, sorties incluses.
- `steam_databricks.py` : la source du notebook (format « Databricks notebook source »), importable dans un workspace.
- `captures_databricks/` : captures d'écran de chaque cellule à visualisation, prises dans le workspace. La publication publique des notebooks n'existe plus dans Databricks Free Edition, d'où ces captures et l'export HTML.

Exécution : Databricks Free Edition, compute serverless. Le fichier du bucket Jedha est déposé dans le volume Unity Catalog `workspace.default.steam`. Le serverless de la Free Edition n'ayant pas d'accès Internet sortant, le JSON a été converti en JSON Lines (un jeu par ligne, contenu inchangé) et découpé en 6 parties gzip pour l'envoi par l'interface « Upload to volume ». Spark lit les 6 parties d'un coup (55 691 documents, comme le fichier d'origine).

## Version Spark local (première version)
- `steam_eda.ipynb` / `steam_eda.html` : même analyse exécutée sur un Spark local, graphiques Matplotlib.
- `captures/` : captures des sorties de cette version locale.
- `build_notebook.py` + `interpretations.py` : génèrent le notebook local (code et commentaires).

## Données
`s3://full-stack-bigdata-datasets/Big_Data/Project_Steam/steam_game_output.json` (64 Mo), à placer dans `data/` pour la version locale.

## Principaux résultats
- 8 000+ jeux sortis par an depuis 2020 (+19 % en 2020, année Covid).
- Prix médian 4,99 $, 14 % de jeux gratuits ; 4,5 % en promotion, −58 % en moyenne.
- Action est le genre au plus gros chiffre d'affaires estimé (59 Md$).
- Les jeux traduits en 10 langues et plus atteignent 100 000 propriétaires 4 fois plus souvent (30 % contre 7 %).
