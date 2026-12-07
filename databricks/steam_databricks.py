# Databricks notebook source
# MAGIC %md
# MAGIC # Steam – Le marché du jeu vidéo vu par 55 000 jeux (Databricks + PySpark)
# MAGIC
# MAGIC **Contexte.** Ubisoft prépare un nouveau jeu et veut comprendre l'écosystème Steam : quels facteurs jouent sur la popularité et les ventes d'un jeu, et quelles sont les tendances du marché.
# MAGIC
# MAGIC **Données.** Export Steam/SteamSpy du bucket Jedha (`s3://full-stack-bigdata-datasets/Big_Data/Project_Steam/steam_game_output.json`) : un document JSON par jeu, schéma imbriqué. Copié dans le volume `workspace.default.steam`.
# MAGIC
# MAGIC **Outils.** Databricks (compute serverless, Free Edition), **PySpark** pour toute la préparation et les agrégations (`getField`, `explode`, `split`, fonctions de date et de texte, `groupBy`, fenêtres), et **l'outil de visualisation Databricks** (`display()` puis onglets de visualisation) pour les graphiques.
# MAGIC
# MAGIC **Plan.** 1. Chargement et nettoyage · 2. Vue macro · 3. Genres · 4. Plateformes · 5. Ce qui fait un jeu populaire · 6. Conclusions pour Ubisoft

# COMMAND ----------

from pyspark.sql import functions as F, Window

# Fichier du bucket Jedha (s3://full-stack-bigdata-datasets/Big_Data/Project_Steam/steam_game_output.json, 64 Mo),
# déposé dans un volume Unity Catalog. Le compute serverless de la Free Edition n'a pas d'accès Internet sortant :
# le fichier a été converti en JSON Lines (un jeu par ligne, contenu inchangé) et découpé en 6 parties gzip
# pour l'envoi par l'interface « Upload to volume ». Spark lit les 6 parties d'un coup.
spark.sql("CREATE VOLUME IF NOT EXISTS workspace.default.steam")
raw = spark.read.json("/Volumes/workspace/default/steam/steam_part*.json.gz")
print(f"{raw.count():,} documents")
raw.printSchema()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Chargement et nettoyage

# COMMAND ----------

df = (raw.select("data.*")
      .filter(F.col("type") == "game")                                   # 1 « hardware » écarté
      .withColumn("price_usd", F.expr("try_cast(price AS double)") / 100)        # prix stocké en cents, en texte
      .withColumn("discount", F.expr("try_cast(discount AS int)"))
      .withColumn("required_age", F.expr(r"try_cast(regexp_extract(required_age, '(\\d+)', 1) AS int)"))
      .withColumn("release", F.coalesce(F.expr("try_to_date(release_date, 'yyyy/M/d')"),   # formats mixtes : jour absent
                                         F.expr("try_to_date(release_date, 'yyyy/M')")))
      .withColumn("year", F.year("release"))
      # owners = "20,000 .. 50,000" -> bornes numériques et milieu de fourchette
      .withColumn("owners_low", F.expr(r"try_cast(regexp_replace(split(owners, ' \\.\\. ')[0], ',', '') AS bigint)"))
      .withColumn("owners_high", F.expr(r"try_cast(regexp_replace(split(owners, ' \\.\\. ')[1], ',', '') AS bigint)"))
      .withColumn("owners_mid", (F.col("owners_low") + F.col("owners_high")) / 2)
      .withColumn("reviews", F.col("positive") + F.col("negative"))
      .withColumn("positive_ratio", F.when(F.col("reviews") > 0, F.col("positive") / F.col("reviews")))
      .withColumn("genres", F.array_remove(F.split(F.coalesce("genre", F.lit("")), r",\s*"), ""))
      .withColumn("langs", F.array_remove(F.split(F.regexp_replace(F.coalesce("languages", F.lit("")), r"\[b\]\*\[/b\]|\*", ""), r",\s*"), ""))
      .withColumn("n_langs", F.size("langs"))
      .withColumn("windows", F.col("platforms").getField("windows"))
      .withColumn("mac", F.col("platforms").getField("mac"))
      .withColumn("linux", F.col("platforms").getField("linux"))
      .withColumn("n_platforms", F.col("windows").cast("int") + F.col("mac").cast("int") + F.col("linux").cast("int"))
      .withColumn("est_revenue", F.col("owners_mid") * F.col("price_usd")))   # proxy grossier : propriétaires × prix actuel

n = df.count()
print(f"{n:,} jeux")
display(df.select(
    F.round(F.avg(F.col("release").isNull().cast("int")) * 100, 2).alias("% date illisible"),
    F.round(F.avg((F.col("publisher") == "").cast("int")) * 100, 2).alias("% sans éditeur"),
    F.round(F.avg((F.size("genres") == 0).cast("int")) * 100, 2).alias("% sans genre"),
    F.round(F.avg((F.col("reviews") == 0).cast("int")) * 100, 2).alias("% sans avis")))

# COMMAND ----------

display(df.select("name", "price_usd", "owners", "owners_mid", "year", "genres", "n_langs", "n_platforms", "positive_ratio").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** 55 690 jeux (un matériel écarté). Les données sont propres : moins de 0,3 % de dates illisibles, d'éditeurs ou de genres manquants. Trois transformations étaient nécessaires :
# MAGIC - le **prix** est stocké en centimes, sous forme de texte ;
# MAGIC - le **nombre de propriétaires** est une fourchette (« 20,000 .. 50,000 ») : on garde les deux bornes et le milieu ;
# MAGIC - les **genres et les langues** sont des listes dans une chaîne de caractères : `split` puis `explode` pour les compter.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Vue macro

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.1 Quels éditeurs publient le plus ?

# COMMAND ----------

pub = (df.filter(F.col("publisher") != "").groupBy("publisher")
         .agg(F.count("*").alias("jeux"), F.round(F.avg("positive_ratio") * 100, 1).alias("pct_avis_positifs"))
         .orderBy(F.desc("jeux")).limit(15))
display(pub)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** Le marché est très fragmenté : le premier éditeur, **Big Fish Games** (jeux casual), ne publie que 422 jeux sur 55 690, soit moins de 1 %. **Ubisoft arrive 9e avec 127 jeux** et 77,6 % d'avis positifs, dans la moyenne. Parmi les gros éditeurs, Sekai Project (86,5 %) et SEGA (85,6 %) sont les mieux notés ; Strategy First le moins bien (56,2 %).

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.2 Les jeux les mieux notés

# COMMAND ----------

best = (df.filter(F.col("reviews") >= 10000)
          .select("name", "publisher", "year", "reviews", F.round(F.col("positive_ratio") * 100, 1).alias("pct_positifs"))
          .orderBy(F.desc("pct_positifs"), F.desc("reviews")).limit(15))
display(best)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** Parmi les jeux qui ont au moins 10 000 avis, les mieux notés dépassent tous 98 % d'avis positifs. On y trouve **surtout des studios indépendants** (A Short Hike, Vampire Survivors, ULTRAKILL, Hades) aux côtés de Valve (Portal 2, Half-Life: Alyx). La qualité perçue ne dépend pas de la taille de l'éditeur.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.3 Les sorties par année (et l'effet Covid)

# COMMAND ----------

years = (df.filter(F.col("year").between(2006, 2022)).groupBy("year").agg(F.count("*").alias("jeux_sortis"))
           .withColumn("periode", F.when(F.col("year").isin(2020, 2021), "Covid (2020-2021)").otherwise("autres années"))
           .orderBy("year"))
display(years)   # 2022 arrêté au 11 novembre

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** Les sorties explosent à partir de 2014 (ouverture de Steam aux indépendants avec Greenlight puis Direct) : de 471 jeux en 2013 à 6 017 en 2017. **La période Covid marque un nouveau record** : 8 305 jeux en 2020, +19 % par rapport à 2019, puis 8 823 en 2021. 2022 n'est pas complète (données arrêtées au 11 novembre) : 7 455 jeux en 10 mois et demi, soit un rythme proche de 2021.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.4 Prix et réductions

# COMMAND ----------

display(df.select(
    F.round(F.avg((F.col("discount") > 0).cast("int")) * 100, 1).alias("pct_jeux_en_promotion"),
    F.round(F.avg(F.when(F.col("discount") > 0, F.col("discount"))), 1).alias("remise_moyenne_pct"),
    F.round(F.expr("percentile_approx(price_usd, 0.5)"), 2).alias("prix_median_usd"),
    F.round(F.avg("price_usd"), 2).alias("prix_moyen_usd")))

# COMMAND ----------

tranches = (df.withColumn("tranche", F.when(F.col("price_usd") == 0, "1. gratuit")
                                      .when(F.col("price_usd") < 5, "2. < 5 $")
                                      .when(F.col("price_usd") < 10, "3. 5-10 $")
                                      .when(F.col("price_usd") < 20, "4. 10-20 $")
                                      .when(F.col("price_usd") < 40, "5. 20-40 $")
                                      .otherwise("6. ≥ 40 $"))
              .groupBy("tranche").agg(F.count("*").alias("jeux"))
              .withColumn("pct_jeux", F.round(F.col("jeux") / n * 100, 1)).orderBy("tranche"))
display(tranches)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** Steam est un marché de **petits prix** : prix médian 4,99 $, 14 % de jeux gratuits, 78,5 % à moins de 10 $ (gratuits compris), seulement 5,3 % à 20 $ et plus. Au moment de l'export, **4,5 % des jeux étaient en promotion**, avec une remise moyenne élevée (−58 %) : les soldes sont rares mais profondes.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.5 Les langues les plus représentées

# COMMAND ----------

langs = (df.select(F.explode("langs").alias("langue")).withColumn("langue", F.trim("langue"))
           .groupBy("langue").agg(F.count("*").alias("jeux"))
           .withColumn("pct_jeux", F.round(F.col("jeux") / n * 100, 1))
           .orderBy(F.desc("jeux")).limit(15))
display(langs)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** L'anglais est quasi universel (99 %). Viennent ensuite **l'allemand (25 %), le français (24 %), le russe (23 %), le chinois simplifié (23 %) et l'espagnol (22 %)**, puis le japonais (19 %). Les trois quarts des jeux ne sont donc pas traduits dans les grandes langues européennes ou asiatiques.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 2.6 Les restrictions d'âge

# COMMAND ----------

age = (df.withColumn("classe", F.when(F.col("required_age") >= 18, "18 ans et +")
                               .when(F.col("required_age") >= 16, "16-17 ans")
                               .when(F.col("required_age") > 0, "moins de 16 ans")
                               .otherwise("aucune restriction"))
         .groupBy("classe").agg(F.count("*").alias("jeux"))
         .withColumn("pct", F.round(F.col("jeux") / n * 100, 2)).orderBy(F.desc("jeux")))
display(age)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** **98,8 % des jeux n'ont aucune restriction d'âge** déclarée sur Steam. Les jeux interdits aux moins de 16 ou 18 ans sont marginaux : 0,55 % au total (306 jeux). Le champ est souvent laissé vide par les éditeurs, donc ce chiffre sous-estime probablement les contenus adultes.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Les genres

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.1 Genres les plus représentés, les mieux notés et les plus lucratifs

# COMMAND ----------

g = df.select("appid", "positive_ratio", "reviews", "owners_mid", "est_revenue", "price_usd", "publisher",
              "windows", "mac", "linux", F.explode("genres").alias("genre"))
gstats = (g.groupBy("genre")
           .agg(F.count("*").alias("jeux"),
                F.round(F.avg("positive_ratio") * 100, 1).alias("pct_avis_positifs"),
                F.round(F.expr("percentile_approx(owners_mid, 0.5)")).alias("proprietaires_medians"),
                F.round(F.sum("est_revenue") / 1e9, 2).alias("ca_estime_mds_usd"),
                F.round(F.expr("percentile_approx(price_usd, 0.5)"), 2).alias("prix_median_usd"))
           .filter(F.col("jeux") >= 200).orderBy(F.desc("jeux")))
display(gstats)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** **« Indie » est présent sur 71 % des jeux** (39 681), suivi d'Action (43 %), Casual (40 %) et Adventure (38 %). Un jeu ayant en moyenne plusieurs genres, les totaux dépassent 100 %. Le jeu médian a 10 000 propriétaires (la fourchette la plus basse) quel que soit le genre, sauf **Free to Play et Massively Multiplayer (35 000)** : la gratuité élargit l'audience.

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.**
# MAGIC - **Ratio d'avis positifs** : les écarts entre genres sont faibles (69 à 74 %), avec Casual, Indie et Adventure en tête. **Massively Multiplayer est nettement en dessous (63 %, contre 74 % tous jeux confondus)** : les jeux en ligne massifs déçoivent davantage.
# MAGIC - **Chiffre d'affaires estimé** (propriétaires × prix actuel, une approximation grossière) : **Action domine (59 Md$)**, devant Adventure (37 Md$), Indie (32 Md$) et RPG (27 Md$). Les Free to Play apparaissent à 0 car leurs revenus viennent des achats en jeu, absents des données : ce n'est pas un genre non rentable.

# COMMAND ----------

# MAGIC %md
# MAGIC ### 3.2 Les éditeurs ont-ils des genres favoris ?

# COMMAND ----------

top_pub = [r.publisher for r in pub.limit(8).collect()]
pg = g.filter(F.col("publisher").isin(top_pub)).groupBy("publisher", "genre").agg(F.count("*").alias("jeux"))
w = Window.partitionBy("publisher").orderBy(F.desc("jeux"))
tot = df.filter(F.col("publisher").isin(top_pub)).groupBy("publisher").agg(F.count("*").alias("total"))
fav = (pg.withColumn("rang", F.row_number().over(w)).filter("rang <= 2").join(tot, "publisher")
         .withColumn("pct_jeux_editeur", F.round(F.col("jeux") / F.col("total") * 100, 1))
         .orderBy("publisher", "rang"))
display(fav)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** Oui, la plupart des gros éditeurs sont spécialisés : **Big Fish Games, 8floor et HH-Games publient presque exclusivement du Casual** (99 à 100 %), **Choice of Games du RPG textuel** (99 %). Les éditeurs « AAA » sont plus diversifiés : SEGA et Square Enix ont environ la moitié de leurs jeux en Action, Square Enix autant en RPG.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Les plateformes

# COMMAND ----------

plat = df.select(F.explode(F.array(*[F.struct(F.lit(p).alias("plateforme"), F.col(p).cast("int").alias("dispo"))
                                    for p in ["windows", "mac", "linux"]])).alias("p")).select("p.*")
display(plat.groupBy("plateforme").agg(F.round(F.avg("dispo") * 100, 1).alias("pct_jeux")).orderBy(F.desc("pct_jeux")))

# COMMAND ----------

gp = (g.groupBy("genre").agg(F.count("*").alias("jeux"),
                             F.round(F.avg(F.col("mac").cast("int")) * 100, 1).alias("pct_mac"),
                             F.round(F.avg(F.col("linux").cast("int")) * 100, 1).alias("pct_linux"))
        .filter("jeux >= 500").orderBy(F.desc("pct_mac")))
display(gp)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** **100 % des jeux tournent sous Windows**, seulement 23 % sur Mac et 15 % sur Linux. La compatibilité varie peu selon le genre : Strategy (28 % Mac) et Indie (25 %) sont les mieux portés, Early Access (15 %) et Utilities les moins. Un jeu en accès anticipé se concentre d'abord sur Windows.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Qu'est-ce qui fait un jeu populaire ?
# MAGIC
# MAGIC On mesure la popularité par le **nombre de propriétaires** (fourchette SteamSpy) et on regarde, pour chaque facteur, la **part de jeux qui atteignent au moins 100 000 propriétaires** (12 % des jeux). Ce sont des associations, pas des causes.

# COMMAND ----------

df2 = df.withColumn("succes", (F.col("owners_low") >= 100000).cast("int"))
print(f"Jeux à ≥ 100 000 propriétaires : {df2.agg(F.avg('succes')).first()[0]:.1%}")

def taux(facteur, expr):
    return (df2.withColumn("modalite", expr).groupBy("modalite")
               .agg(F.count("*").alias("jeux"), F.round(F.avg("succes") * 100, 1).alias("pct_100k_proprietaires"))
               .withColumn("facteur", F.lit(facteur)))

facteurs = (taux("1. langues", F.when(F.col("n_langs") <= 1, "a. 1 langue").when(F.col("n_langs") <= 4, "b. 2-4 langues")
                                .when(F.col("n_langs") <= 9, "c. 5-9 langues").otherwise("d. 10 langues et +"))
    .unionByName(taux("2. plateformes", F.concat(F.lit("plateformes : "), F.col("n_platforms").cast("string"))))
    .unionByName(taux("3. prix", F.when(F.col("price_usd") == 0, "a. gratuit").when(F.col("price_usd") < 10, "b. < 10 $")
                                  .when(F.col("price_usd") < 30, "c. 10-30 $").otherwise("d. ≥ 30 $")))
    .unionByName(taux("4. statut", F.when(F.array_contains("genres", "Early Access"), "Early Access")
                                    .when(F.array_contains("genres", "Indie"), "Indé (hors EA)").otherwise("Autres")))
    .select("facteur", "modalite", "jeux", "pct_100k_proprietaires").orderBy("facteur", "modalite"))
display(facteurs)

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** 12 % des jeux atteignent au moins 100 000 propriétaires. Ce taux varie fortement selon :
# MAGIC - **les langues** : 7 % pour un jeu en 1 langue, **30 % à partir de 10 langues**. C'est l'écart le plus net ;
# MAGIC - **les plateformes** : 10 % sur Windows seul, **21 % sur les trois plateformes** ;
# MAGIC - **le prix** : 7 % sous 10 $, 20 % pour les gratuits, **35 % à 30 $ et plus**. Un prix élevé n'attire pas en soi : il signale un jeu à gros budget, mieux marketé ;
# MAGIC - **le statut** : les jeux en Early Access réussissent moins (8 %) que les autres jeux non indépendants (18 %).
# MAGIC
# MAGIC Ce sont des associations, pas des causes : un gros studio traduit plus, porte sur plus de plateformes et vend plus cher.

# COMMAND ----------

corr = df.filter(F.col("reviews") >= 50).select(
    F.corr(F.log1p("owners_mid"), F.col("n_langs")).alias("proprietaires_vs_langues"),
    F.corr(F.log1p("owners_mid"), F.col("n_platforms")).alias("proprietaires_vs_plateformes"),
    F.corr(F.log1p("owners_mid"), F.col("price_usd")).alias("proprietaires_vs_prix"),
    F.corr(F.col("positive_ratio"), F.log1p("owners_mid")).alias("avis_positifs_vs_proprietaires"))
display(corr.select([F.round(c, 2).alias(c) for c in corr.columns]))

# COMMAND ----------

# MAGIC %md
# MAGIC **Lecture.** Sur les jeux d'au moins 50 avis, **le nombre de langues est le facteur le plus lié au nombre de propriétaires** (r = 0,22), loin devant les plateformes et le prix (≈ 0,1). La qualité perçue n'est presque pas liée à la popularité (r = 0,07) : un jeu très apprécié peut rester confidentiel.

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Conclusions pour Ubisoft

# COMMAND ----------

# MAGIC %md
# MAGIC | Constat | Chiffre clé | Recommandation pour Ubisoft |
# MAGIC | --- | --- | --- |
# MAGIC | Marché saturé, très fragmenté | 55 690 jeux, 8 000+ sorties par an depuis 2020 | Se différencier par la visibilité, pas par le volume |
# MAGIC | La traduction est le facteur le plus lié au succès | 30 % de succès à 10 langues et +, contre 7 % à 1 langue | Sortir en 10 langues au moins : allemand, français, russe, chinois, espagnol, japonais en priorité |
# MAGIC | La compatibilité multi-plateforme aide | 21 % sur 3 plateformes, contre 10 % sur Windows seul | Prévoir Mac et Linux (ou Steam Deck) dès la sortie |
# MAGIC | Action reste le genre le plus lucratif | 59 Md$ de CA estimé | Viser Action, éventuellement Action-RPG (27 Md$ pour RPG) |
# MAGIC | Les jeux très bien notés sont souvent indépendants | > 98 % d'avis positifs | La qualité et l'originalité priment sur le budget |
# MAGIC | Les MMO déçoivent | 63 % d'avis positifs contre 74 % en moyenne | Éviter le massivement multijoueur, ou investir fortement dans le service |
# MAGIC | Les soldes sont rares mais fortes | 4,5 % en promo, −58 % en moyenne | Prévoir des promotions ponctuelles et profondes |
# MAGIC
# MAGIC **Limites.** Le nombre de propriétaires est une fourchette SteamSpy, le chiffre d'affaires une estimation (prix actuel × milieu de fourchette, hors achats en jeu), et les données s'arrêtent en novembre 2022.
