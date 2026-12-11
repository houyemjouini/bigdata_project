# Analyse : ponctualité des TGV par liaison

La liaison la moins ponctuelle est **Italie → Paris Lyon (66,97 %)**, et la **gestion du trafic** est la cause de retard
dominante sur 9 des 10 pires liaisons. Chiffres issus de l'exécution du pipeline (dbt + DuckDB) ;
le détail de la reproduction est dans le [README](README.md).

## 1. Problématique et jeu de données

**Question.** Quelles liaisons TGV ont eu la plus faible ponctualité à l'arrivée depuis 2018, et quelle cause de retard y domine ?

**Définition.** Ponctualité = 1 − trains en retard à l'arrivée / trains ayant circulé (prévus − annulés).
Un train est « à l'heure » selon le seuil SNCF : moins de 5 min (trajet de moins d'1h30), 10 min (1h30 à 3h), 15 min (plus de 3h).

| Fiche | Valeur |
| --- | --- |
| Nom | Régularité mensuelle TGV par liaisons (AQST), SNCF Voyageurs |
| Source | [data.gouv.fr](https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons) |
| Licence | ODbL (Open Database License) |
| Téléchargement | 27/11/2026, sha256 `f04ac89b158fa7ff998154e476319c23e94f95340e01a275955bee20a40fde26` |
| Taille | 2 909 439 octets (2,9 Mo) |
| Format | CSV, séparateur `;`, 26 colonnes, 15 425 lignes physiques pour 12 907 enregistrements |
| Grain | Une ligne par mois et par liaison (gare de départ, gare d'arrivée), de janvier 2018 à 2026 |

**Schéma (26 colonnes en 5 familles).**

- Identifiants : mois, service (National / International), gare de départ, gare d'arrivée.
- Volumes : circulations prévues, trains annulés.
- Retards : trains en retard au départ et à l'arrivée, retards moyens, trains à plus de 15, 30 et 60 min.
- Causes : 6 pourcentages (externes, infrastructure, gestion du trafic, matériel roulant, gestion en gare, voyageurs).
- Commentaires libres : 3 champs texte, parfois sur plusieurs lignes.

## 2. Pipeline et choix techniques

Un Job Kubernetes dépose le fichier brut sur S3 ; dbt + DuckDB construit ensuite silver et gold en Parquet sur S3,
et un script Python indépendant vérifie le résultat.

```mermaid
flowchart LR
  subgraph Bronze
    A[Open data SNCF<br/>CSV 2,9 Mo] --> B[Job Kubernetes<br/>curl + aws s3 cp<br/>taille et sha256] --> C[(S3 bronze<br/>regularite_tgv.csv)]
  end
  subgraph Silver
    D[dbt + DuckDB<br/>types, 7 règles qualité, tests] --> E[(S3 silver Parquet<br/>+ quarantaine + qualité)]
  end
  subgraph Gold
    F[dbt + DuckDB<br/>ponctualité, causes, par année] --> G[(S3 gold Parquet<br/>route_punctuality, route_yearly)]
    H[Vérification Python<br/>module csv, sans DuckDB]
  end
  C --> D
  E --> F
  C -- relit le brut --> H
  H -- compare --> G
```

| Étape | Choix | Alternative écartée | Raison et mesure |
| --- | --- | --- | --- |
| Ingestion | Job Kubernetes (curl + aws-cli) | Dépôt manuel par l'interface Onyxia | Rejouable, tracé dans les logs, contrôle de taille et d'empreinte |
| Stockage | CSV brut en bronze, Parquet ensuite | Tout garder en CSV | Parquet 2,5 fois plus petit et requête 7 fois plus rapide (voir les mesures ci-dessous) |
| Transformation | dbt + DuckDB | PySpark | Même résultat, mais Spark met 23,5 s contre 0,2 s pour DuckDB, surtout à cause de son démarrage (13,6 s) |
| Format de table | Fichiers Parquet | Iceberg + Polaris | Une seule écriture par exécution, sans mise à jour concurrente ; Polaris et PostgreSQL saturaient le quota Onyxia (4 CPU, 4 Go, 20 Go) |
| Requêtes gold | DuckDB | Trino | Pas besoin d'un moteur distribué pour 2,9 Mo |
| Vérification | Python, module `csv` | La même requête dans DuckDB | Un outil différent ne reproduit pas la même erreur |

### Mesures sur Onyxia (11/12/2026)

Même requête (agrégation par liaison) lancée 5 fois, temps médian. Scripts : `src/benchmark/bench_formats.py` et `src/benchmark/bench_spark.py`.

```mermaid
xychart-beta
  title "Temps de requête DuckDB (s)"
  x-axis ["CSV x1", "Parquet x1", "CSV x100", "Parquet x100"]
  y-axis "secondes" 0 --> 1.8
  bar [0.0786, 0.0116, 1.6559, 0.0503]
```

```mermaid
xychart-beta
  title "Taille du fichier (Mo)"
  x-axis ["CSV x1", "Parquet x1", "CSV x100", "Parquet x100"]
  y-axis "Mo" 0 --> 300
  bar [2.91, 1.15, 289.56, 6.40]
```

| Jeu | Lignes | CSV (Mo / s) | Parquet (Mo / s) | Gain Parquet |
| --- | --- | --- | --- | --- |
| x1 | 12 907 | 2,91 / 0,079 | 1,15 / 0,012 | 2,5x plus petit, 6,8x plus rapide |
| x100 | 1 290 700 | 289,56 / 1,656 | 6,40 / 0,050 | 45x plus petit, 33x plus rapide |

```mermaid
xychart-beta
  title "Spark local contre DuckDB, même requête (s)"
  x-axis ["Spark : démarrage", "Spark : requête", "Spark : total", "DuckDB : total"]
  y-axis "secondes" 0 --> 25
  bar [13.59, 9.94, 23.54, 0.20]
```

Les deux moteurs trouvent la même liaison la moins ponctuelle (Italie → Paris Lyon, 66,9711 %) et le même top 5.
À cette taille, Spark paie surtout le démarrage de la JVM : il n'apporte rien tant que les données tiennent sur une machine.

**Idempotence.** Relancer le pipeline réécrit les mêmes fichiers (même clé S3, Parquet remplacé), donc jamais de doublon.

## 3. Qualité des données

73 enregistrements sur 12 907 (0,6 %) sont en quarantaine, tous de 2020. Rien n'est supprimé en silence :
chaque ligne bronze finit en silver ou en quarantaine (test dbt `assert_bronze_rows_accounted_for`).

| Problème constaté | Exemple réel | Lignes | Traitement |
| --- | --- | --- | --- |
| Commentaire sur plusieurs lignes | « Ce mois-ci, l'OD a été touchée par les incidents suivants : » puis retour à la ligne (Le Mans → Paris Montparnasse, janv. 2018) | 351 | Lecture CSV avec guillemets : 1 enregistrement, commentaire non utilisé |
| Aucun train n'a circulé (tout annulé) | 50 liaisons en avril 2020 | 73 | Quarantaine |
| Trains en retard alors qu'aucun n'a circulé | Inclus dans les 73 ci-dessus | 63 | Quarantaine (incohérence) |
| Les 6 causes ne font pas 100 % | 89 mois/liaisons | 89 | Ligne gardée, exclue du calcul des causes |
| Doublon mois/liaison | Aucun trouvé | 0 | Règle active, première ligne valide gardée |
| Gare vide ou « 0 » (signalée sur le forum data.gouv) | Aucune dans la version téléchargée | 0 | Règle active, quarantaine |

**Explication.** Les 73 lignes rejetées datent toutes de 2020, dont 50 d'avril (premier confinement, 17 mars au 11 mai)
et les autres de mai à décembre. Les garder aurait donné des ponctualités incalculables (division par zéro) ou négatives.

**Choix de traitement.**

- Lecture de toutes les colonnes en texte puis conversion avec `TRY_CAST` : une valeur invalide devient NULL et est comptée, au lieu de faire planter la lecture.
- Quarantaine plutôt que suppression : les lignes rejetées restent consultables sur S3 avec la raison du rejet.
- Causes incohérentes gardées : elles ne faussent pas la ponctualité, seulement la répartition des causes.
- Gares déjà cohérentes : seuls les espaces et la casse sont normalisés.

## 4. Résultats et limites

| Rang | Liaison | Mois | Ponctualité | Retard moyen | > 15 min | Cause dominante |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | Italie → Paris Lyon | 100 | 66,97 % | 15,5 min | 33,1 % | Gestion du trafic |
| 2 | Chambéry Challes les Eaux → Paris Lyon | 104 | 72,86 % | 10,5 min | 22,3 % | Gestion du trafic |
| 3 | Lyon Part Dieu → Lille | 105 | 73,55 % | 11,6 min | 22,2 % | Gestion du trafic |
| 4 | Mâcon Loché → Paris Lyon | 105 | 73,81 % | 9,4 min | 20,1 % | Gestion du trafic |
| 5 | Lyon Part Dieu → Marne la Vallée | 104 | 74,60 % | 9,5 min | 18,2 % | Gestion du trafic |
| 6 | Paris Est → Stuttgart | 104 | 76,43 % | 11,6 min | 23,2 % | Externes |
| 7 | Lyon Part Dieu → Marseille St Charles | 105 | 77,41 % | 9,6 min | 17,7 % | Gestion du trafic |
| 8 | Douai → Paris Nord | 105 | 77,87 % | 4,9 min | 7,1 % | Gestion du trafic |
| 9 | Arras → Paris Nord | 105 | 77,99 % | 5,2 min | 7,6 % | Gestion du trafic |
| 10 | Marseille St Charles → Lille | 104 | 78,03 % | 11,4 min | 22,0 % | Gestion du trafic |

Classement restreint aux liaisons observées au moins 24 mois. Les causes sont pondérées par le nombre de trains en retard.

**Évolution des 3 pires liaisons (ponctualité par année, %).** Vers Paris Lyon, chutes en 2021 et 2025 ;
Lyon → Lille recule de 2021 à 2024. 2026 est une année incomplète.

| Liaison | 2018 | 2019 | 2020 | 2021 | 2022 | 2023 | 2024 | 2025 | 2026 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Italie → Paris Lyon | 61,4 | 73,1 | 72,4 | **60,4** | 66,4 | 72,2 | 73,9 | 66,1 | 63,2 |
| Chambéry → Paris Lyon | 68,0 | 81,0 | 77,9 | **68,1** | 69,8 | 75,6 | 79,0 | 71,1 | 68,3 |
| Lyon Part Dieu → Lille | 70,2 | 71,0 | 80,2 | 81,2 | 74,5 | 72,9 | **68,5** | 74,5 | 72,0 |

**Lecture.** 6 des 10 pires liaisons partent de Lyon Part Dieu ou arrivent à Paris Lyon, donc l'axe Sud-Est concentre
les retards. Douai et Arras ont peu de retards longs (7 %) mais beaucoup de petits retards.

**Vérification indépendante.** Le même calcul refait en Python pur (module `csv`, sans DuckDB ni dbt) donne des valeurs
identiques pour les 3 pires liaisons (mois, trains, retards, ponctualité) et pour les totaux (3 423 034 trains,
501 757 en retard) : `VERIFICATION PASSED`.

**Limites.**

- Un même TGV compte dans plusieurs liaisons : les totaux ne donnent pas une ponctualité nationale.
- « Italie » regroupe plusieurs gares italiennes, ce n'est pas une gare.
- 2026 est une année incomplète ; données mensuelles, pas train par train.
- Les causes sont déclarées par la SNCF, sans détail des incidents.
- Les commentaires libres ne sont pas exploités.

## 5. Et si les données étaient 100 fois plus grosses ?

Avec environ 290 Mo et 1,3 million de lignes, l'architecture resterait la même ; seuls le format de stockage et le
partitionnement changeraient.

**Mesure.** `src/benchmark/bench_formats.py --scale 100` recopie le fichier 100 fois et mesure la même requête sur le
CSV et sur le Parquet (taille et temps pour x1 et x100). Les lignes recopiées se ressemblent, donc le Parquet x100 se
compresse mieux qu'il ne le ferait avec de vraies données : la mesure donne une tendance, pas une prévision exacte.
Résultat : à x100, la requête sur le CSV passe à 1,66 s alors qu'elle reste à 0,05 s sur le Parquet (section 2).

**Ce qui changerait.**

- **Format :** le bronze reste en CSV, mais silver et gold sont déjà en Parquet ; à cette taille, lire le CSV à chaque exécution devient le coût principal.
- **Partitionnement :** écrire le silver partitionné par année, pour ne relire que l'année utile (partition pruning).
- **Chargement incrémental :** ne traiter que les nouveaux mois au lieu de tout recalculer (modèle dbt `incremental`).
- **Format de table :** passer à Iceberg pour les mises à jour sûres et l'historique (time travel).
- **Moteur :** DuckDB tient encore sur une seule machine à quelques centaines de Mo. Spark ou Trino ne deviennent utiles qu'au-delà de ce qu'une machine peut traiter, c'est-à-dire bien plus que x100.

## 6. Preuves

Exécution complète sur Onyxia le 11/12/2026 ; les chiffres sont identiques à ceux de l'exécution locale.
Toutes les captures sont dans le dossier [`evidence/`](evidence/) ; chacune montre le namespace `user-h-jouini-ece` et la date.

| Capture | Ce qu'elle prouve |
| --- | --- |
| [01](evidence/01_k8s_secret_configmap.png) | Secret, ConfigMap et Job d'ingestion Kubernetes terminé (1/1) |
| [02](evidence/02_bucket_raw.png) | Fichier brut déposé sur S3 par le Job (2 909 439 octets) |
| [03](evidence/03_dbt_build.png) | `dbt build` : modèles et tests passés |
| [04](evidence/04_quality_report.png) | Rapport qualité |
| [05](evidence/05_gold_result.png) | Résultat gold : 10 pires liaisons et évolution annuelle |
| [06](evidence/06_bucket_processed.png) | Données traitées sur S3 (silver, gold, quarantine, quality) |
| [07](evidence/07_verification.png) | Vérification indépendante : `VERIFICATION PASSED` |
| [08](evidence/08_bench_formats.png) | Benchmark CSV contre Parquet |
| [09](evidence/09_bench_spark.png) | Benchmark Spark contre DuckDB |
