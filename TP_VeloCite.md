# TP — « VéloCité » : ordonnancer, orchestrer et synchroniser un pipeline PySpark de vélos en libre-service

> Travaux pratiques associés au support **« Ordonnancement & Orchestration — Apache Spark et PySpark »** (Mr. KELLA).

---

## (a) Titre, domaine métier, objectifs, durée, prérequis

**Domaine choisi : trafic vélo urbain.** VéloCité est le réseau de vélos en libre-service d'une métropole fictive : 40 stations, 2 500 vélos (40 % électriques), une semaine de trajets (du lundi 02/11/2026 au dimanche 08/11/2026). Les données sont **synthétisées localement avec numpy** (pas de téléchargement, pas de compte).
*Pourquoi ce domaine ?* Il contient naturellement les trois pièges du cours : une **clé chaude** (la station « Gare Centrale » = 35 % des départs → skew), des **small files** (les bornes déposent 1 fichier par heure), et des **événements en retard** (la 4G des bornes décroche → watermark).

**Objectifs pédagogiques** — à la fin du TP, vous savez :

1. Prouver la *lazy evaluation* et lire un DAG Spark (stages, `Exchange`) — **Ch.1**
2. Mesurer l'effet d'une politique d'ordonnancement (FIFO vs FAIR) et lire les niveaux de localité — **Ch.2**
3. Appliquer « **1 partition = 1 tâche** », régler `spark.sql.shuffle.partitions`, utiliser **AQE**, corriger un skew par **salting**, compacter des small files — **Ch.3**
4. Écrire un pipeline rejouable à **checkpoints**, l'orchestrer avec **cron + verrou** puis **Airflow** (retries, **SLA**, alerte, **backfill**) — **Ch.4**
5. Observer le **shuffle barrier**, corriger un straggler par **speculative execution**, synchroniser un flux par **watermark** + `checkpointLocation` — **Ch.5**
6. Publier des KPI dans un **dashboard 100 % gratuit** (Streamlit + rapport HTML autonome + Spark UI / History Server)

**Durée** : 6 h (≈ 5 h d'étapes guidées + 1 h de questions d'entretien et de correction avec `CORRIGE.md`).

**Prérequis** : Python 3.10+ (3.11 recommandé), Java 17 (ou 21), 8 Go de RAM, ~2 Go de disque, notions SQL/Linux. Docker uniquement pour l'option 4.C. Windows : utilisez **WSL2** (Ubuntu).

---

## (b) Architecture du TP

```
                         ┌──────────────────────────────── ORCHESTRATION (Ch.4) ───────────────────────────────┐
                         │   cron + flock (4.A)      OU      Airflow 2.10.5 : DAG velocite_nightly (4.B / 4.C) │
                         │   start >> extract_clean >> curate >> quality_gate >> build_marts >> publish        │
                         │                     └──────────┴────────────┴──────────────> alert_on_failure (KO)  │
                         └───────────────┬─────────────────────────────────────────────────────────────────────┘
                                         │  python jobs/0X_*.py --date {{ ds }}   (1 run = 1 jour, rejouable)
                                         │
  ┌──────────────┐        ┌──────────────▼───────────────── ORDONNANCEMENT (Ch.2/3/5) ──────────────────────────┐
  │ 00_generate  │        │ SparkSession local[4]  (4 slots)     |  mini-cluster standalone : master :7077      │
  │ numpy seed42 │        │ DAG Scheduler : job → stages (séparés │  worker-1 127.0.0.2 (2 cores)               │
  └──────┬───────┘        │ par les shuffles) → 1 tâche/partition │  worker-2 127.0.0.3 (2 cores)  (speculation)│
         │                └──────────────┬──────────────────────────────────────────────────────────────────────┘
         ▼                               ▼
 
  data/landing/date=YYYY-MM-DD/trips_HH.csv  (168 small files, 339 360 lignes « sales »)
         │  01_extract_clean  (filtres + dropDuplicates)                                       ──► CHECKPOINT 1
         ▼
  
  data/stage/trips_clean/date=…/*.parquet  (333 312 lignes)
         │  02_curate  (enrichissement + broadcast join stations + repartition("trip_date"))   ──► CHECKPOINT 2
         ▼
  
  data/curated/trips/trip_date=…/  (7 fichiers)       ──► 03_quality (assert BLOQUANT)         ──► 04_marts
         ▼
  
  data/marts/{kpi_daily, hourly, stations, user_mix}  ──►  DASHBOARDS gratuits (Étape 6)
                                                            ├─ Streamlit  http://localhost:8501
  exercises/ex6 : data/stream/in/*.json ─► Structured       ├─ rapport_kpi.html (hors-ligne)
     Streaming (watermark 10 min, fenêtres 5 min,           ├─ Spark UI :4040 / History Server :18080
     checkpointLocation) ─► data/stream/out_windows         └─ Master UI :8081 / Airflow UI :8080
```

---

## (c) Fichiers à créer (arborescence du projet `velocite-tp/`)

```
velocite-tp/
├── requirements.txt                      # versions figées
├── TP.md / CORRIGE.md / README.md        # énoncé, corrigé, démarrage rapide
├── common/__init__.py
├── common/spark_utils.py                 # fabrique unique de SparkSession (local[4], AQE, event logs…)
├── conf/fairscheduler.xml                # pools Spark FAIR (etl / bi)                       Ch.2
├── conf/capacity-scheduler.xml           # files YARN Capacity proposées (etl/bi/adhoc)      Ch.2
├── jobs/00_generate_data.py              # Étape 1 : génération reproductible
├── jobs/01_extract_clean.py              # Étape 2 : landing → stage   (checkpoint 1)       Ch.4
├── jobs/02_curate.py                     # Étape 2 : stage → curated   (checkpoint 2)       Ch.3/4
├── jobs/03_quality.py                    # Étape 2 : QA bloquant                              Ch.4
├── jobs/04_marts.py                      # Étape 2 : marts pour le dashboard
├── exercises/ex1_lazy_dag.py             # Ch.1 lazy evaluation & DAG
├── exercises/ex2_scheduling.py           # Ch.2 FIFO vs FAIR + localité
├── exercises/ex3_partitioning.py         # Ch.3 partitions, AQE, skew, salting, small files
├── exercises/ex5_sync.py                 # Ch.5 shuffle barrier, speculation, barrier mode
├── exercises/ex6_streaming_watermark.py  # Ch.5.5 watermark + checkpointLocation
├── cluster/start_cluster.sh | stop_cluster.sh   # mini-cluster standalone 1 master + 2 workers
├── orchestration/cron/velocite_nightly.sh       # cron + flock + retries                 Ch.4.4
├── orchestration/dags/velocite_nightly.py       # DAG Airflow                            Ch.4.3
├── orchestration/docker/Dockerfile              # image Airflow + Java 17 + PySpark
├── docker-compose.yml                           # Airflow standalone en Docker
├── dashboard/figures.py | app.py | export_html.py  # Streamlit + rapport HTML              Étape 6
└── scripts/history_server.sh | check_all.sh     # History Server, validation de bout en bout
```

Le projet complet est fourni dans l'archive `velocite-tp.zip` : vous pouvez soit le décompresser, soit recopier chaque fichier depuis ce document.

---

## (d) Versions exactes des outils (toutes gratuites, licences open source)

| Outil | Version testée | Licence | Rôle |
|---|---|---|---|
| Python | **3.11** (3.10–3.11 OK) | PSF | langage |
| OpenJDK | **17** recommandé (testé aussi en 21) | GPLv2 + Classpath Exception | JVM de Spark |
| PySpark (Spark embarqué) | **3.5.10** | Apache-2.0 | moteur + Spark UI + History Server + standalone |
| numpy / pandas / pyarrow | 1.26.4 / 2.2.3 / 17.0.0 | BSD-3 / BSD-3 / Apache-2.0 | génération, lecture Parquet |
| Apache Airflow | **2.10.5** (pip ou image `apache/airflow:2.10.5-python3.11`) | Apache-2.0 | orchestrateur |
| Streamlit | **1.40.2** | Apache-2.0 | dashboard |
| Plotly | 5.24.1 | MIT | graphiques |
| Docker Engine + Compose v2 | ≥ 24 / ≥ 2.20 | Apache-2.0 | option 4.C seulement |

> **Choix assumés.** (1) Spark 3.5 et Airflow 2.x car ce sont les versions du support de cours ; Airflow 2.10.5 est la dernière 2.x et accepte encore `airflow dags backfill`. (2) Docker : **Docker Engine** (Linux/WSL2) est gratuit ; Docker Desktop est payant pour les grandes entreprises → alternatives gratuites : Rancher Desktop ou Podman. (3) Dashboard : **Streamlit** plutôt que Grafana/Superset — zéro base de données, zéro compte, il lit directement les Parquet produits par Spark.

---

# Déroulé du TP

## Étape 0 — Setup de l'environnement (20 min)

```bash
# 0.1 Java (Ubuntu / WSL2). macOS : brew install openjdk@17
sudo apt-get update && sudo apt-get install -y openjdk-17-jdk-headless python3.11 python3.11-venv
java -version                      # doit afficher : openjdk version "17.x"

# 0.2 Projet + environnement virtuel du TP
unzip velocite-tp.zip && cd velocite-tp      # (ou créez l'arborescence (c) à la main)
python3.11 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt              # pyspark 3.5.10, numpy, pandas, pyarrow, streamlit, plotly
```

`requirements.txt` :

```text
pyspark==3.5.10
numpy==1.26.4
pandas==2.2.3
pyarrow==17.0.0
streamlit==1.40.2
plotly==5.24.1
```

Le helper commun, utilisé par **tous** les scripts — `common/spark_utils.py` :

```python
"""
common/spark_utils.py — Fabrique unique de SparkSession pour tout le TP VéloCité.
"""
import os                                   # lecture des variables d'environnement
from pathlib import Path                    # chemins portables Linux/macOS/WSL

from pyspark.sql import SparkSession        # point d'entrée de Spark SQL

PROJECT_ROOT = Path(__file__).resolve().parent.parent              # …/velocite-tp
DATA = Path(os.environ.get("VELOCITE_DATA", PROJECT_ROOT / "data"))  # landing → stage → curated → marts
EVENTS = PROJECT_ROOT / "spark-events"                              # event logs pour le History Server


def zone(name: str) -> str:
    """Renvoie le chemin absolu d'une zone du data lake (ex : zone('curated/trips'))."""
    return str(DATA / name)


def build_spark(app_name: str, extra_conf: dict | None = None) -> SparkSession:
    """Construit (ou récupère) la SparkSession du TP avec la config pédagogique."""
    EVENTS.mkdir(parents=True, exist_ok=True)              # le History Server exige que le dossier existe
    builder = (
        SparkSession.builder
        .appName(app_name)                                  # nom visible dans Spark UI (localhost:4040)
        .master(os.environ.get("SPARK_MASTER", "local[4]")) # 4 slots => "1 partition = 1 tâche" lisible
        .config("spark.sql.shuffle.partitions", "16")       # Ch.3 : 200 par défaut = trop pour un laptop
        .config("spark.sql.adaptive.enabled", "true")       # Ch.1/3 : AQE (stratégie DYNAMIQUE)
        .config("spark.sql.session.timeZone", "UTC")        # horodatages stables
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")  # Ch.5.4 : sink idempotent par partition
        .config("spark.eventLog.enabled", "true")           # garde l'historique des jobs après l'arrêt
        .config("spark.eventLog.dir", f"file://{EVENTS}")   # … dans ./spark-events
        .config("spark.driver.memory", os.environ.get("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.ui.showConsoleProgress", "false")    # console propre
    )
    for key, value in (extra_conf or {}).items():           # surcharges propres à un exercice
        builder = builder.config(key, value)
    spark = builder.getOrCreate()                           # crée la session (ou réutilise l'existante)
    spark.sparkContext.setLogLevel("WARN")                  # on masque les logs INFO
    return spark
```

> **Choix : `local[4]` plutôt que `local[*]`.** Avec 4 slots fixes, tout le monde obtient les **mêmes nombres de partitions et de tâches** que ceux annoncés dans ce TP, quel que soit le nombre de cœurs du portable.

> ### Validation Étape 0
> ```bash
> python -c "import pyspark, streamlit, plotly; print(pyspark.__version__, streamlit.__version__, plotly.__version__)"
> python -c "import sys; sys.path.insert(0,'.'); from common.spark_utils import build_spark; s=build_spark('t'); print(s.sparkContext.defaultParallelism); s.stop()"
> ```
> Attendu : `3.5.10 1.40.2 5.24.1` puis `4` (= 4 slots).

---

## Étape 1 — Génération des données (15 min) · *Ch.3.3, 3.4, 4.2*

Fichier `jobs/00_generate_data.py` (extraits commentés — le fichier complet est dans l'archive) :

```python
SEED = 42                                       # graine fixe => mêmes données pour tous
START = date(2026, 11, 2)                       # lundi 2 novembre 2026
N_DAYS = 7                                      # une semaine complète
WEEKDAY_TRIPS, WEEKEND_TRIPS = 52_000, 38_000   # volumes journaliers exacts (total 336 000)
N_STATIONS = 40                                 # stations S00 … S39
HOT_STATION_SHARE = 0.35                        # S00 "Gare Centrale" = 35 % des départs => SKEW

def station_probs(rng):
    tail = 1.0 / np.arange(1, N_STATIONS) ** 0.6           # Zipf doux pour S01..S39
    tail = tail / tail.sum() * (1 - HOT_STATION_SHARE)     # ils se partagent 65 %
    return np.concatenate([[HOT_STATION_SHARE], tail])

def hour_probs():                                          # pointes 8 h et 18 h (domicile-travail)
    h = np.arange(24)
    p = 0.2 + 3 * np.exp(-((h - 8) ** 2) / 3) + 3.5 * np.exp(-((h - 18) ** 2) / 4)
    p[:6] *= 0.3                                           # la nuit est calme
    return p / p.sum()

# … gen_day() tire heure, durée lognormale (médiane 12 min), stations, vitesse, type de vélo,
#     type d'usager et calcule le prix (abonné : 0 € les 30 premières min ; occasionnel : 3 € ; +1 €/30 min ; VAE +1 €)

# --- Injection des défauts qualité (positions disjointes) ---
bad = rng.choice(len(df), size=1_680 + 1_008, replace=False)
df.loc[bad[:1_680], "duration_s"] *= -1                    # 1 680 durées négatives
df.loc[bad[1_680:], "start_station"] = None               # 1 008 stations manquantes
dups = df.loc[rng.choice(good_idx, size=3_360, replace=False)]  # 3 360 doublons (ré-injections)

# --- Écriture : 1 fichier par (jour, heure) => 168 SMALL FILES ---
for (d, h), part in df.groupby(["_d", "_h"]):
    out = landing / f"date={d}"                            # partitionnement « Hive » : date=YYYY-MM-DD
    out.mkdir(parents=True, exist_ok=True)
    part.drop(columns=["_d", "_h"]).to_csv(out / f"trips_{h}.csv", index=False)
```

Schéma d'un trajet : `trip_id, bike_id, start_station, end_station, start_ts, duration_s, distance_km, bike_type, user_type, price_eur` + référentiel `data/ref/stations.csv` (`station_id, station_name, capacity`).

```bash
python jobs/00_generate_data.py
```

> ### Validation Étape 1
> ```bash
> python jobs/00_generate_data.py && find data/landing -name "*.csv" | wc -l && du -sh data/landing
> ```
> Attendu :
> ```
> Lignes brutes écrites : 339 360
> Fichiers landing      : 168
> Part de S00 (départs) : 34.9%
> 168
> 25M	data/landing
> ```
> Comptabilité : 336 000 valides + 3 360 doublons = 339 360 ; après nettoyage : 336 000 − 1 680 − 1 008 = **333 312**.

---

## Étape 2 — Pipeline PySpark avec checkpoints (45 min) · *Ch.4.2, 3.4, 5.4*

Règle d'or du cours : **chaque étape écrit un point de contrôle ; si l'étape N échoue, on rejoue N — jamais N-1.** Chaque job accepte `--date YYYY-MM-DD` : c'est ce qui rend l'orchestration et le **backfill** possibles à l'Étape 4.

### 2.1 `jobs/01_extract_clean.py` — landing → stage (CHECKPOINT 1)

```python
SCHEMA = T.StructType([                               # schéma EXPLICITE : pas d'inferSchema
    T.StructField("trip_id", T.StringType()),         # (inferSchema lancerait un job complet => pas lazy)
    T.StructField("bike_id", T.StringType()),
    T.StructField("start_station", T.StringType()),
    T.StructField("end_station", T.StringType()),
    T.StructField("start_ts", T.TimestampType()),
    T.StructField("duration_s", T.IntegerType()),
    T.StructField("distance_km", T.DoubleType()),
    T.StructField("bike_type", T.StringType()),
    T.StructField("user_type", T.StringType()),
    T.StructField("price_eur", T.DoubleType()),
])

def main(run_date):
    spark = build_spark(f"velocite-01-extract-{run_date or 'all'}")
    src = zone("landing")
    raw = (spark.read
           .option("header", "true")
           .option("basePath", src)                       # conserve la colonne de partition "date"
           .schema(SCHEMA.add("date", T.DateType()))      # "date" vient du nom de dossier date=…
           .csv(f"{src}/date={run_date}" if run_date else src))
    n_raw = raw.count()                                   # ACTION n°1 : volume brut
    clean = (raw
             .filter(F.col("duration_s") > 0)             # règle 1 : pas de durée négative
             .filter(F.col("start_station").isNotNull())  # règle 2 : station de départ connue
             .dropDuplicates(["trip_id"]))                # règle 3 : idempotence des ré-injections
    (clean.write
          .mode("overwrite")                              # + partitionOverwriteMode=dynamic (helper)
          .partitionBy("date")                            # => seule la date rejouée est remplacée
          .parquet(zone("stage/trips_clean")))            # CHECKPOINT 1
    n_clean = spark.read.parquet(zone("stage/trips_clean")).where(
        F.col("date") == run_date if run_date else F.lit(True)).count()
    print(f"[01] brut={n_raw} | propre={n_clean} | rejetées={n_raw - n_clean}")
    spark.stop()
```

### 2.2 `jobs/02_curate.py` — stage → curated (CHECKPOINT 2)

```python
stage = spark.read.parquet(zone("stage/trips_clean"))                 # relit le CHECKPOINT 1
if run_date:
    stage = stage.where(F.col("date") == run_date)                    # partition pruning
stations = (spark.read.option("header", "true").option("inferSchema", "true")
            .csv(zone("ref/stations.csv")))                           # 40 lignes
curated = (stage
           .withColumn("trip_date", F.col("date"))                    # clé de partition métier
           .withColumn("hour", F.hour("start_ts"))
           .withColumn("is_weekend", F.dayofweek("start_ts").isin(1, 7))   # 1 = dim, 7 = sam
           .withColumn("duration_min", F.round(F.col("duration_s") / 60, 1))
           .withColumn("speed_kmh", F.round(F.col("distance_km") / (F.col("duration_s") / 3600), 1))
           .join(F.broadcast(stations.withColumnRenamed("station_id", "start_station")),
                 "start_station", "left")                             # petite table => broadcast, pas de shuffle
           .drop("date"))
(curated
 .repartition("trip_date")             # 1 partition Spark par jour => 1 fichier par dossier (anti small files §3.4)
 .write.mode("overwrite")
 .partitionBy("trip_date")
 .parquet(zone("curated/trips")))      # CHECKPOINT 2
```

### 2.3 `jobs/03_quality.py` — QA **bloquant**

```python
m = df.agg(                                                   # 1 seul passage = 1 job pour toutes les métriques
    F.count("*").alias("n"),
    F.countDistinct("trip_id").alias("n_ids"),
    F.sum((F.col("duration_s") <= 0).cast("int")).alias("neg_dur"),
    F.sum(F.col("start_station").isNull().cast("int")).alias("null_st"),
    F.sum(F.col("station_name").isNull().cast("int")).alias("unknown_st"),
).first()
threshold = min_rows or (MIN_TRIPS_PER_DAY if run_date else MIN_TRIPS_TOTAL)   # 30 000 / jour, 300 000 / semaine
checks = {
    f"volume >= {threshold}": m.n >= threshold,
    "trip_id unique": m.n == m.n_ids,
    "aucune durée <= 0": (m.neg_dur or 0) == 0,
    "aucune station nulle": (m.null_st or 0) == 0,
    "toutes stations au référentiel": (m.unknown_st or 0) == 0,
}
for name, ok in checks.items():
    print(f"  [{'OK' if ok else 'KO'}] {name}")
spark.stop()
assert all(checks.values()), f"QA KO : {m.asDict()}"         # => code retour 1 : l'orchestrateur s'arrête
print(f"QA OK : {m.n} lignes")
```

L'option `--min-rows` sert à **simuler un KO** (Étape 4).

### 2.4 `jobs/04_marts.py` — marts du dashboard

Quatre tables : `kpi_daily` (trajets, CA, durée moyenne, % VAE par jour), `hourly` (jour × heure), `stations` (classement des départs), `user_mix` (usager × vélo). Chacune est écrite avec `coalesce(1)` (fusion locale **sans shuffle**, §3.2) car elle est minuscule.

```bash
python jobs/01_extract_clean.py
python jobs/02_curate.py
python jobs/03_quality.py
python jobs/04_marts.py
```

> ### Validation Étape 2
> ```
> [01] brut=339360 | propre=333312 | rejetées=6048
> [02] curated écrit : 7 fichier(s) parquet (toutes dates)
>   [OK] volume >= 300000
>   [OK] trip_id unique
>   [OK] aucune durée <= 0
>   [OK] aucune station nulle
>   [OK] toutes stations au référentiel
> QA OK : 333312 lignes
> [04] mart kpi_daily : 7 lignes
> [04] mart hourly    : 168 lignes
> [04] mart stations  : 40 lignes
> [04] mart user_mix  : 4 lignes
> ```
> **Test d'idempotence (exactly-once pratique, §5.4)** : rejouer un jour ne crée aucun doublon.
> ```bash
> python jobs/01_extract_clean.py --date 2026-11-04   # [01] brut=52477 | propre=51593 | rejetées=884
> python jobs/03_quality.py                           # QA OK : 333312 lignes   (toujours 333 312)
> ```
> **Test du QA bloquant** : `python jobs/03_quality.py --date 2026-11-04 --min-rows 60000; echo $?` → `[KO] volume >= 60000`, `AssertionError`, code retour `1`.

---

## Étape 3 — Exercices de répartition et d'ordonnancement (75 min)

### 3.1 Lazy evaluation et DAG · *Ch.1.2–1.3* — `exercises/ex1_lazy_dag.py`

```python
sc.setJobGroup("ex1", "démo lazy evaluation")             # tous les jobs du script sont tagués "ex1"

def jobs_lances() -> int:
    return len(sc.statusTracker().getJobIdsForGroup("ex1"))   # nb de jobs réellement exécutés

df = spark.read.parquet(zone("curated/trips"))            # (1) seul le SCHÉMA est lu (footers Parquet)
n_read = jobs_lances()
t0 = time.perf_counter()
df2 = df.filter(F.col("user_type") == "occasionnel")      # (2) plan logique : filtre
df3 = df2.groupBy("start_station").agg(F.sum("price_eur").alias("ca"))  # (3) agrégation => shuffle futur
df4 = df3.orderBy(F.desc("ca"))                           # (4) tri global => 2e shuffle futur
print(f"3 transformations définies en {(time.perf_counter()-t0)*1000:.0f} ms — jobs supplémentaires : {jobs_lances() - n_read}")
df4.explain()                                             # chaque 'Exchange' = une frontière de stage
df4.show(5)                                               # ACTION => Catalyst optimise PUIS exécute
```

```bash
python exercises/ex1_lazy_dag.py      # laissez le script en pause et ouvrez http://localhost:4040
```

> ### Validation 3.1
> ```
> Après spark.read.parquet : 1 job (schéma uniquement, 0 ligne de données)
> 3 transformations définies en ~200 ms — jobs supplémentaires : 0
> Nombre d'Exchange (shuffles) dans le plan : 2
> |          S00|120484.0|        ← S00 domine aussi le CA des occasionnels
> Action show() : ~4 s — jobs supplémentaires : 2
> Pushdown du filtre visible ?  OUI   (PushedFilters: [IsNotNull(user_type), EqualTo(user_type,occasionnel)])
> ```

**Questions** : (Q1) Pourquoi `spark.read.parquet` lance-t-il 1 job alors que `filter` n'en lance aucun ? (Q2) Combien de stages verrez-vous dans l'onglet *Stages* pour `show()` et pourquoi ? (Q3) Distinguez ce que fait **Catalyst** (ordonnancement *intra-job*) de ce que ferait Airflow.

### 3.2 Politiques d'ordonnancement FIFO vs FAIR · *Ch.2.1–2.4* — `exercises/ex2_scheduling.py`

Scénario : à 08:00 l'ETL lourd (80 tâches × 0,5 s) occupe les 4 slots quand un analyste lance la requête « top 3 stations ». Spark possède un ordonnanceur **interne** FIFO (défaut) ou FAIR, avec des pools — même logique que les files YARN du cours.

`conf/fairscheduler.xml` :

```xml
<allocations>
  <pool name="etl">                              <!-- batch lourd -->
    <schedulingMode>FIFO</schedulingMode>
    <weight>1</weight>
    <minShare>0</minShare>
  </pool>
  <pool name="bi">                               <!-- requêtes interactives -->
    <schedulingMode>FAIR</schedulingMode>
    <weight>2</weight>                           <!-- 2x plus de parts que l'ETL -->
    <minShare>2</minShare>                       <!-- 2 slots garantis dès qu'une requête BI arrive -->
  </pool>
</allocations>
```

Cœur du script :

```python
def etl_lourd(sc):
    sc.setLocalProperty("spark.scheduler.pool", "etl")                    # pool du thread courant
    sc.parallelize(range(80), 80).map(lambda x: time.sleep(0.5) or x).count()   # 80 partitions = 80 tâches

def requete_bi(spark, result):
    spark.sparkContext.setLocalProperty("spark.scheduler.pool", "bi")
    t0 = time.perf_counter()
    top = (spark.read.parquet(zone("curated/trips"))
           .groupBy("start_station").count().orderBy(F.desc("count")).limit(3).collect())
    result["latence"] = time.perf_counter() - t0

def scenario(mode):                                                       # "FIFO" puis "FAIR"
    conf = {"spark.scheduler.mode": mode}
    if mode == "FAIR":
        conf["spark.scheduler.allocation.file"] = str(PROJECT_ROOT / "conf" / "fairscheduler.xml")
    spark = build_spark(f"velocite-ex2-{mode}", conf)
    # ETL dans un thread, puis la requête BI 1 s plus tard dans un autre thread ; on chronomètre la BI.
    # En mode FAIR on lit aussi la localité de chaque tâche via l'API REST : /api/v1/applications/<id>/stages/…/taskList
```

```bash
python exercises/ex2_scheduling.py
```

> ### Validation 3.2 (temps indicatifs, l'ordre de grandeur compte)
> ```
> [FIFO] latence requête BI = 13.6 s | top3 = [('S00', 116851), ('S01', 24344), ('S02', 15867)]
> [FAIR] latence requête BI = 1.9 s  | top3 = [('S00', 116851), ('S01', 24344), ('S02', 15867)]
> [FAIR] niveaux de localité observés : {'NODE_LOCAL': 2, 'PROCESS_LOCAL': 90}
> Gain de latence BI avec FAIR : x7.0
> ```
> Critère de réussite : latence FIFO ≥ 3 × latence FAIR.

**Exercice papier 2.C (YARN, 10 min)** : complétez `conf/capacity-scheduler.xml` pour trois équipes VéloCité (`etl` 60 %, `bi` 30 %, `adhoc` 10 %) et justifiez chaque `maximum-capacity`. Puis rappelez l'ordre de préférence de localité **NODE_LOCAL > RACK_LOCAL > ANY** (en local, Spark ajoute `PROCESS_LOCAL`, le niveau le plus favorable : la donnée est déjà dans la JVM de l'exécuteur). Soumission sur un vrai YARN : `spark-submit --master yarn --queue etl jobs/02_curate.py`.

### 3.3 Répartition, AQE, skew, salting, small files · *Ch.3.1–3.4* — `exercises/ex3_partitioning.py`

Extraits clés :

```python
def rows_per_partition(df):        # taille de CHAQUE partition sans collecter les données (cours §3.1)
    return df.rdd.mapPartitions(lambda it: [sum(1 for _ in it)]).collect()

# 3.A small files : 168 CSV de ~150 Ko
landing = spark.read.option("header", "true").csv(zone("landing"))
print(landing.rdd.getNumPartitions())                           # Spark REGROUPE les petits fichiers
spark.conf.set("spark.sql.files.maxPartitionBytes", str(1024 * 1024))   # 1 Mo => ?

# 3.C coalesce (pas de shuffle) vs repartition (Exchange RoundRobinPartitioning)
# 3.D shuffle.partitions = 4 / 16 / 200, AQE false puis true → nb de tâches du stage "reduce"

# 3.E SALTING — agrégation en 2 phases
SALT = 10
salted = trips.withColumn("salt", (F.rand(seed=7) * SALT).cast("int"))
phase1 = salted.groupBy("start_station", "salt").agg(F.sum("price_eur").alias("ca_part"))  # S00 éclatée en 10
phase2 = phase1.groupBy("start_station").agg(F.round(F.sum("ca_part"), 2).alias("ca"))     # recomposition

# 3.F AQE skew join : broadcast interdit pour forcer un SortMergeJoin, seuils abaissés pour un petit TP
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
spark.conf.set("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", "256KB")
spark.conf.set("spark.sql.adaptive.advisoryPartitionSizeInBytes", "128KB")
result = trips.select("start_station", "trip_id", "duration_min", "hour").join(stations, "start_station") \
              .groupBy("hour").agg(F.count("*").alias("n"), F.max("trip_id").alias("last_id"))
result.collect()                                                  # le plan FINAL n'existe qu'après l'action
"SortMergeJoin(skew=true)" in result._jdf.queryExecution().executedPlan().toString()

# 3.G compaction : 168 CSV -> 1 Parquet par date
spark.read.option("header", "true").csv(zone("landing")).repartition("date") \
     .write.mode("overwrite").partitionBy("date").parquet(zone("compacted/trips"))
```

```bash
python exercises/ex3_partitioning.py
```

> ### ✅ Validation 3.3 (sortie réelle)
> ```
> ======== 3.A Lecture de 168 small files
> Partitions à la lecture (maxPartitionBytes=128m) : 6
> Partitions à la lecture (maxPartitionBytes=1m)   : 168
> ======== 3.B 1 partition = 1 tâche
> Partitions curated : 4
> repartition(16) => 16 partitions, lignes min/max = 20831/20833
> Tâches par stage du count() : [4, 16, 1] => [lecture 4 fichiers | 16 partitions = 16 tâches | agrégat final]
> ======== 3.C coalesce vs repartition
> coalesce(2)    : partitions = 2 | Exchange ajouté ? NON (Coalesce)
> repartition(2) : Exchange RoundRobinPartitioning présent ? True
> ======== 3.D spark.sql.shuffle.partitions x AQE
> AQE=false shuffle.partitions=4   => tâches de reduce = 4   | ~0.9 s
> AQE=false shuffle.partitions=16  => tâches de reduce = 16  | ~0.5 s
> AQE=false shuffle.partitions=200 => tâches de reduce = 200 | ~2.0 s
> AQE=true  shuffle.partitions=4   => tâches de reduce = 1   | ~0.3 s
> AQE=true  shuffle.partitions=16  => tâches de reduce = 1   | ~0.3 s
> AQE=true  shuffle.partitions=200 => tâches de reduce = 1   | ~0.3 s
> ======== 3.E Skew sur start_station + salting
> Clé chaude : S00 = 116851 trajets (35.1% du total)
> Hash par station : max=121159 | médiane=11222 | ratio max/médiane = 10.8  (> 10 => skew, checklist §3)
> Hash par (station, salt) : max=37004 | médiane=18147 | ratio = 2.0
> Résultat salé == résultat naïf ? OUI (0 écarts)
> ======== 3.F AQE skew join
> SortMergeJoin(skew=true) dans le plan final ? True
> Lecture 'coalesced and skewed' (partition S00 découpée) ? True
> ======== 3.G Compaction des small files
> Fichiers avant : 168 CSV  =>  après : 7 Parquet
> ```

**Questions** : (Q4) Pourquoi 6 partitions et pas 168 à la lecture ? (indice : `spark.sql.files.openCostInBytes` = 4 Mo) (Q5) Pourquoi la courbe 4 / 16 / 200 est-elle « en U » sans AQE ? (Q6) Le salting fait passer le ratio de 10,8 à 2,0 : pourquoi pas à 1,0 ? (Q7) Pourquoi la **speculative execution** ne résout-elle **pas** le skew de S00 ?

---

## Étape 4 — Orchestration (60 min) · *Ch.4.1–4.4*

Trois options, de la plus simple à la plus « production ». Les options **4.A et 4.B ont été exécutées** ; pour 4.C, le `docker-compose.yml` a été validé (`docker compose config`) mais l'image n'a pas pu être construite dans l'environnement de rédaction (accès Docker Hub fermé). Si 4.C coince chez vous, 4.B donne exactement la même UI Airflow sans Docker.

### 4.A Orchestrateur minimal viable : cron + verrou — `orchestration/cron/velocite_nightly.sh`

```bash
#!/usr/bin/env bash
set -euo pipefail                                            # 1re étape en échec => arrêt de la chaîne
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PY="${PY:-$ROOT/.venv/bin/python}"                           # cron n'a pas votre PATH !
RUN_DATE="${1:-$(date -d yesterday +%F 2>/dev/null || date -v-1d +%F)}"   # J-1 (GNU ou macOS)
RETRIES=2
LOCK="/tmp/velocite_nightly.lock"
mkdir -p "$ROOT/logs"

exec 9>"$LOCK"                                               # descripteur 9 ouvert sur le fichier verrou
if ! flock -n 9; then                                        # verrou NOYAU : libéré même après kill -9
  echo "$(date '+%F %T') [SKIP] run déjà en cours (verrou $LOCK) — abandon"
  exit 75                                                    # EX_TEMPFAIL
fi

run_step () {                                                # retry simple par étape
  local name=$1; shift
  for attempt in $(seq 1 $((RETRIES + 1))); do
    echo "$(date '+%F %T') [START] $name (tentative $attempt) date=$RUN_DATE"
    if "$PY" "$ROOT/$@" ; then echo "$(date '+%F %T') [OK]    $name"; return 0; fi
    echo "$(date '+%F %T') [FAIL]  $name"; sleep 5
  done
  echo "$(date '+%F %T') [ALERTE] pipeline KO à l'étape $name" | tee -a "$ROOT/logs/alerts.log"
  return 1
}
run_step extract  jobs/01_extract_clean.py --date "$RUN_DATE"
run_step curate   jobs/02_curate.py        --date "$RUN_DATE"
run_step qa       jobs/03_quality.py       --date "$RUN_DATE"
run_step marts    jobs/04_marts.py
echo "$(date '+%F %T') [DONE]  pipeline $RUN_DATE publié"
```

> **Choix : `flock` plutôt que `[ -f $LOCK ]` du cours** — le test-puis-touch du cours a une *race condition* et laisse un verrou orphelin si le script est tué ; `flock` est atomique et libéré par le noyau. (Sous macOS : `brew install flock`.)

```bash
chmod +x orchestration/cron/velocite_nightly.sh
# Test du verrou : 2 lancements simultanés
./orchestration/cron/velocite_nightly.sh 2026-11-05 & sleep 3; ./orchestration/cron/velocite_nightly.sh 2026-11-05; wait
# Installation : crontab -e  puis ajoutez (chemins absolus !)
# 0 2 * * * /home/<vous>/velocite-tp/orchestration/cron/velocite_nightly.sh >> /home/<vous>/velocite-tp/logs/cron.log 2>&1
```

> ### ✅ Validation 4.A
> Le 2e lancement affiche `[SKIP] run déjà en cours (verrou /tmp/velocite_nightly.lock) — abandon` (code 75) ; le 1er :
> ```
> [START] extract (tentative 1) date=2026-11-05
> [01] brut=52538 | propre=51605 | rejetées=933
> [OK]    extract … [OK]    curate … QA OK : 51605 lignes … [OK]    marts
> [DONE]  pipeline 2026-11-05 publié
> ```

### 4.B Airflow 2.10.5 en local (pip, sans Docker) — **testé**

Airflow a ses propres contraintes de dépendances : on l'installe dans un **second venv** et il appelle les jobs avec le python du TP (`VELOCITE_PYTHON`).

```bash
python3.11 -m venv ~/airflow-venv && source ~/airflow-venv/bin/activate
pip install "apache-airflow==2.10.5" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"

cd velocite-tp
export AIRFLOW_HOME=~/airflow-velocite
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_FOLDER=$PWD/orchestration/dags
export VELOCITE_HOME=$PWD
export VELOCITE_PYTHON=$PWD/.venv/bin/python
export VELOCITE_RETRY_DELAY_S=5
airflow db migrate
airflow standalone            # UI http://localhost:8080 ; mot de passe admin affiché dans la console
```

Le DAG — `orchestration/dags/velocite_nightly.py` :

```python
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule

HOME = os.environ.get("VELOCITE_HOME", "/opt/velocite")         # racine du projet
PY = os.environ.get("VELOCITE_PYTHON", "python")                 # python qui possède pyspark
RETRY_S = int(os.environ.get("VELOCITE_RETRY_DELAY_S", "60"))


def spark_cmd(script, *args):
    return f"cd {HOME} && {PY} {script} " + " ".join(args)        # {{ ds }} = date logique du run


def alerte(**ctx):                                               # remplace Slack/PagerDuty (gratuit)
    msg = f"{datetime.now():%F %T} [ALERTE] velocite_nightly KO pour ds={ctx['ds']} run_id={ctx['run_id']}"
    Path(HOME, "logs").mkdir(exist_ok=True)
    with open(Path(HOME, "logs", "alerts.log"), "a") as f:
        f.write(msg + "\n")
    print(msg)


default_args = dict(
    owner="data-eng-velocite",
    retries=2,                                   # chaque TÂCHE est rejouée 2 fois (pas tout le flux)
    retry_delay=timedelta(seconds=RETRY_S),
    sla=timedelta(minutes=30),                   # SLA : "SLA miss" si non terminée 30 min après l'échéance du run
    execution_timeout=timedelta(minutes=45),
)

with DAG(
    dag_id="velocite_nightly",
    start_date=datetime(2026, 11, 2),
    schedule="0 2 * * *",                        # tous les jours à 02:00 (schedule_interval est déprécié)
    catchup=False,                               # pas de rattrapage auto : on fera un BACKFILL explicite
    max_active_runs=1,                           # = le verrou du cron
    max_active_tasks=1,                          # 1 Spark local à la fois sur un laptop
    default_args=default_args,
    params={"qa_min_rows": 30000},               # seuil QA surchargeable au déclenchement
    tags=["velocite", "spark", "tp"],
) as dag:
    start = EmptyOperator(task_id="start")
    extract = BashOperator(task_id="extract_clean",
                           bash_command=spark_cmd("jobs/01_extract_clean.py", "--date {{ ds }}"))
    curate = BashOperator(task_id="curate", bash_command=spark_cmd("jobs/02_curate.py", "--date {{ ds }}"))
    qa = BashOperator(task_id="quality_gate",
                      bash_command=spark_cmd("jobs/03_quality.py", "--date {{ ds }}",
                                             "--min-rows {{ params.qa_min_rows }}"))
    marts = BashOperator(task_id="build_marts", bash_command=spark_cmd("jobs/04_marts.py"))
    publish = BashOperator(task_id="publish",
                           bash_command=f"echo '{{{{ ds }}}} publié' >> {HOME}/logs/published.log && echo PUBLISH OK")
    alert = PythonOperator(task_id="alert_on_failure", python_callable=alerte,
                           trigger_rule=TriggerRule.ONE_FAILED)   # ne tourne QUE si une étape amont échoue

    start >> extract >> curate >> qa >> marts >> publish     # l'ORDRE des flèches = l'orchestration
    [extract, curate, qa, marts] >> alert
```

> **Choix : `BashOperator` plutôt que `SparkSubmitOperator`.** Même commande en cron, en local et dans Airflow, sans provider ni connexion à configurer. En production YARN/K8s, on remplace la commande par `spark-submit --master yarn --queue etl …` ou par `SparkSubmitOperator` (cours §4.3).

Commandes de test (sans UI) :

```bash
mkdir -p logs
airflow dags list-import-errors                                   # attendu : No data found
airflow tasks list velocite_nightly --tree
airflow dags test velocite_nightly 2026-11-03                     # run OK
airflow dags test velocite_nightly 2026-11-04 -c '{"qa_min_rows": 99999}'   # run KO simulé
airflow dags backfill -s 2026-11-02 -e 2026-11-09 velocite_nightly          # BACKFILL des 7 jours
```

> ### Validation 4.B
> - `dags test … 2026-11-03` : `start`, `extract_clean`, `curate`, `quality_gate` (`QA OK : 51560 lignes`), `build_marts`, `publish` (`PUBLISH OK`) → **SUCCESS** ; `alert_on_failure` → **skipped** ; `state=success`.
> - `dags test … -c '{"qa_min_rows": 99999}'` : `quality_gate` → `UP_FOR_RETRY` ×2 puis `FAILED` ; `alert_on_failure` → **SUCCESS** et `logs/alerts.log` contient `[ALERTE] velocite_nightly KO pour ds=2026-11-04` ; `build_marts` = `upstream_failed`, `publish` ne tourne pas (**pas de publication mensongère**).
> - `backfill -s 2026-11-02 -e 2026-11-09` : 7 runs `backfill__2026-11-02T02:00:00+00:00` … `backfill__2026-11-08T02:00:00+00:00`, chacun avec `ds` = le jour traité. ⚠ Avec un schedule à 02:00, la borne `-e` est **exclusive en pratique** : `-e 2026-11-08` s'arrête au run du 07/11.

### 4.C Airflow en Docker (option « comme en prod »)

`orchestration/docker/Dockerfile` :

```dockerfile
FROM apache/airflow:2.10.5-python3.11

USER root
# Java 17 (requis par la JVM Spark) + procps ('ps' utilisé par les scripts Spark)
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /usr/lib/jvm/java-17-tp \
 && apt-get clean && rm -rf /var/lib/apt/lists/*
# Lien stable => même JAVA_HOME sur amd64 (PC) et arm64 (Mac Apple Silicon)
ENV JAVA_HOME=/usr/lib/jvm/java-17-tp

USER airflow
RUN pip install --no-cache-dir \
      "pyspark==3.5.10" "numpy==1.26.4" "pandas==2.2.3" "pyarrow==17.0.0"
```

`docker-compose.yml` (à la racine du projet) :

```yaml
services:
  airflow:
    build: ./orchestration/docker
    image: velocite-airflow:2.10.5
    container_name: velocite-airflow
    command: standalone                                   # webserver + scheduler + triggerer dans 1 conteneur
    user: "${AIRFLOW_UID:-50000}:0"                      # écrit dans ./data avec VOTRE uid
    ports:
      - "8080:8080"                                      # UI Airflow
      - "4040:4040"                                      # Spark UI du job en cours
    environment:
      AIRFLOW__CORE__LOAD_EXAMPLES: "False"
      AIRFLOW__CORE__DAGS_FOLDER: /opt/velocite/orchestration/dags
      AIRFLOW__SCHEDULER__DAG_DIR_LIST_INTERVAL: "30"
      AIRFLOW__WEBSERVER__EXPOSE_CONFIG: "True"
      VELOCITE_HOME: /opt/velocite
      VELOCITE_PYTHON: python
      VELOCITE_RETRY_DELAY_S: "30"
      SPARK_DRIVER_MEMORY: 1g                            # Docker : prévoir >= 4 Go de RAM
    volumes:
      - ./:/opt/velocite
    healthcheck:
      test: ["CMD", "curl", "--fail", "http://localhost:8080/health"]
      interval: 30s
      timeout: 10s
      retries: 5
    restart: unless-stopped
```

```bash
echo "AIRFLOW_UID=$(id -u)" > .env
docker compose config -q && echo "compose OK"
docker compose up -d --build                                   # 1er build : 3-6 min
docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt   # mot de passe de 'admin'
docker compose exec airflow airflow dags unpause velocite_nightly
docker compose exec airflow airflow dags backfill -s 2026-11-02 -e 2026-11-09 velocite_nightly
```

> ### Validation 4.C
> `docker compose ps` → `velocite-airflow … (healthy)` ; http://localhost:8080 → DAG `velocite_nightly` visible, vue *Graph* identique au schéma (b), vue *Grid* : 7 colonnes vertes après le backfill.

---

## Étape 5 — Synchronisation distribuée (50 min) · *Ch.5.1–5.5*

### 5.1 Observer le **shuffle barrier** · *Ch.5.1* — `python exercises/ex5_sync.py barrier`

```python
def map_trajets(idx, it):                      # 8 partitions de "trajets" (station, 1)
    time.sleep(4 if idx == 3 else 0.3)         # la partition 3 est le straggler
    for x in it:
        yield (f"S{x % 4:02d}", 1)

out = (sc.parallelize(range(8000), 8)
       .mapPartitionsWithIndex(map_trajets)    # STAGE 0 (map) : 8 tâches
       .reduceByKey(add, 4)                    # SHUFFLE => frontière de stage
       .collect())                             # STAGE 1 (reduce) : 4 tâches
# puis lecture des launchTime/duration de chaque tâche via l'API REST Spark UI
```

> ### Validation 5.1
> ```
> Résultat : [('S00', 2000), ('S01', 2000), ('S02', 2000), ('S03', 2000)]
> Stage map    : 8 tâches | 7 finies à t≤3.1s | la dernière à t=5.3s
> Stage reduce : 4 tâches | 1re lancée à t=5.4s
> => les reduce ont attendu 2.3s le straggler : SHUFFLE BARRIER (OK)
> ```
> Dans http://localhost:4040 → *Stages* → stage 0 → *Event Timeline* : 7 barres courtes, 1 barre longue, et le stage 1 ne démarre qu'à sa fin.

### 5.2 Stragglers et **speculative execution** · *Ch.5.2* — mini-cluster requis

Deux pièges découverts en testant (ils valent une question d'entretien) : la speculation est **désactivée en mode `local[*]`**, et Spark ne lance **jamais** la copie spéculative sur le **même hôte** que la tâche lente. D'où un mini-cluster standalone gratuit avec 2 « hôtes » sur la boucle locale :

```bash
bash cluster/start_cluster.sh          # attendu : Workers enregistrés : 2/2 — Master UI : http://localhost:8081
python exercises/ex5_sync.py speculation
bash cluster/stop_cluster.sh
```

`cluster/start_cluster.sh` (extrait) :

```bash
SPARK_HOME="$(python -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')"  # Spark livré par pip
export PYSPARK_PYTHON="$(command -v python)"            # les exécuteurs utilisent le python du venv
"$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.master.Master \
  --host 127.0.0.1 --port 7077 --webui-port 8081 > .cluster/logs/master.log 2>&1 &
for i in 2 3; do                                         # worker-1 = 127.0.0.2, worker-2 = 127.0.0.3
  "$SPARK_HOME/bin/spark-class" org.apache.spark.deploy.worker.Worker \
    --host "127.0.0.$i" --cores 2 --memory 1g --webui-port "808$i" spark://127.0.0.1:7077 &
done
```

Cœur de l'exercice :

```python
spark = build_spark(..., {"spark.master": "spark://127.0.0.1:7077",
                          "spark.speculation": enabled,          # false puis true
                          "spark.speculation.multiplier": "1.5", # "tardive" = > 1,5x la médiane
                          "spark.speculation.quantile": "0.75",  # après 75 % des tâches finies
                          "spark.speculation.interval": "200ms"})
def tache(idx, it):
    ctx = TaskContext.get()
    time.sleep(15 if (idx == 0 and ctx.attemptNumber() == 0) else 0.5)   # disque lent : 1re tentative seulement
    yield (idx, ctx.attemptNumber())
```

> ### Validation 5.2
> ```
> speculation=false | durée du stage =  15.5s | partition 0 gagnée par la tentative n°0 (tentative originale)
> speculation=true  | durée du stage =   2.3s | partition 0 gagnée par la tentative n°1 (copie spéculative)
> ```
> macOS : créez d'abord les alias `sudo ifconfig lo0 alias 127.0.0.2 up && sudo ifconfig lo0 alias 127.0.0.3 up`.

### 5.3 Synchronisation explicite : **barrier execution mode** · *Ch.5.3* — `python exercises/ex5_sync.py barrier-mode`

```python
def calc(it):
    ctx = BarrierTaskContext.get()
    time.sleep(ctx.partitionId() * 0.7)       # les tâches arrivent à des moments différents
    arrive = time.time()
    ctx.barrier()                             # TOUTES attendent ici la dernière arrivée
    peers = ctx.allGather(str(sum(it)))       # échange de messages entre tâches (style MPI)
    yield (ctx.partitionId(), arrive, time.time(), peers)

sc.parallelize(range(1, 401), 4).barrier().mapPartitions(calc).collect()   # 4 slots requis
```

> ### Validation 5.3
> ```
> tâche 0 : arrivée t= 1.6s | repart t= 4.6s | allGather=['5050', '15050', '25050', '35050']
> …
> tâche 3 : arrivée t= 3.7s | repart t= 4.7s | allGather=['5050', '15050', '25050', '35050']
> Toutes les tâches repartent APRÈS la dernière arrivée : OK
> ```

### 5.4 Streaming : **watermark** + `checkpointLocation` · *Ch.5.4–5.5* — `exercises/ex6_streaming_watermark.py`

Les bornes de la station S00 émettent un événement par vélo rendu ; on compte les retours par fenêtre de 5 min ; on tolère 10 min de retard. On dépose des fichiers JSON dans un dossier surveillé (1 fichier = 1 micro-batch), puis on **arrête et redémarre** la requête sur le même `checkpointLocation`.

```python
events = (spark.readStream.schema(SCHEMA).option("maxFilesPerTrigger", 1).json(str(IN)))
windows = (events
           .withWatermark("event_time", "10 minutes")                 # retard maximal accepté
           .groupBy(F.window("event_time", "5 minutes"), "station")
           .agg(F.count("*").alias("retours")))
q = (windows.writeStream
     .outputMode("append")                    # une fenêtre n'est émise qu'une fois FERMÉE par le watermark
     .format("parquet").option("path", OUT)   # sink fichier = exactly-once (journal _spark_metadata)
     .option("checkpointLocation", CKPT)      # offsets + état des fenêtres => reprise après crash
     .trigger(processingTime="1 second")
     .start())
# lots : [10:01,10:02,10:04,10:06] -> [10:17] -> [10:03 (retard 14 min), 10:09 (retard 8 min)]
# q.stop() puis redémarrage sur le même checkpoint -> [10:31]
q.processAllAvailable()                       # synchro : attend que tout soit traité
```

> ### Validation 5.4
> ```
> lot 1 [1, 2, 4, 6] -> watermark=2026-11-04T09:56:00.000Z | lignes jetées (retard) : 0
> lot 2 [17] -> watermark=2026-11-04T10:07:00.000Z | lignes jetées (retard) : 0
> lot 3 [3, 9] -> watermark=2026-11-04T10:07:00.000Z | lignes jetées (retard) : 1
> == requête arrêtée, redémarrage sur le même checkpointLocation ==
> lot 4 [31] -> watermark=2026-11-04T10:21:00.000Z
> +-----+-----+-------+-------+
> |debut|  fin|station|retours|
> +-----+-----+-------+-------+
> |10:00|10:05|    S00|      3|
> |10:05|10:10|    S00|      2|
> |10:15|10:20|    S00|      1|
> +-----+-----+-------+-------+
> Total retours comptés : 6 / 9 émis (fenêtre [10:30-10:35] encore ouverte, 10:03 jeté) | jetées par le watermark : 1
> ```

### 5.5 Spark UI et History Server (gratuits)

- Pendant un job : http://localhost:4040 (*Jobs*, *Stages* → *Event Timeline*, *SQL* → plan AQE final, *Executors*).
- Après coup : `bash scripts/history_server.sh` → http://localhost:18080 relit `./spark-events` (tous les runs du TP, y compris ceux lancés par Airflow).

> ### Validation 5.5
> `curl -s localhost:18080/api/v1/applications | python -c "import json,sys; print(len(json.load(sys.stdin)))"` → un nombre ≥ 10 (une application par job lancé).

---

## Étape 6 — Dashboards 100 % gratuits (30 min)

| Composant | URL | Licence | Compte requis |
|---|---|---|---|
| Streamlit (`dashboard/app.py`) | http://localhost:8501 | Apache-2.0 | non |
| Rapport HTML autonome (`dashboard/rapport_kpi.html`) | fichier local | Plotly MIT | non |
| Spark UI / History Server | :4040 / :18080 | Apache-2.0 | non |
| Spark Master UI (mini-cluster) | :8081 | Apache-2.0 | non |
| Airflow UI | :8080 | Apache-2.0 | non (admin local) |

Le dashboard **ne lance pas Spark** : il lit les Parquet des marts avec pandas/pyarrow (démarrage instantané). `dashboard/figures.py` contient le chargement et les graphiques (partagés par l'app et le rapport) ; extrait :

```python
def load():
    out = {name: pd.read_parquet(DATA / "marts" / name)            # 4 marts produits par jobs/04_marts.py
           for name in ("kpi_daily", "hourly", "stations", "user_mix")}
    stream = DATA / "stream" / "out_windows"
    out["stream"] = (pq.read_table(stream).flatten().to_pandas()     # struct 'window' aplati
                     .rename(columns={"window.start": "debut", "window.end": "fin"})
                     if any(stream.glob("*.parquet")) else pd.DataFrame())
    ...

def kpis(d):
    k, s = d["kpi_daily"], d["stations"]
    total = int(k["trips"].sum())
    return {"Trajets (7 j)": f"{total:,}".replace(",", " "),
            "Chiffre d'affaires": f"{k['revenue_eur'].sum():,.0f} €".replace(",", " "),
            "Durée moyenne": f"{(k['avg_duration_min'] * k['trips']).sum() / total:.1f} min",
            "Part VAE": f"{(k['pct_electric'] * k['trips']).sum() / total:.1f} %",
            "Part station S00 (skew)": f"{s['departures'].max() / s['departures'].sum():.1%}"}
```

`dashboard/app.py` (Streamlit) :

```python
st.set_page_config(page_title="VéloCité — Dashboard", page_icon="🚲", layout="wide")
st.title("🚲 VéloCité — Trafic vélo urbain (semaine du 02/11/2026)")

@st.cache_data(ttl=60)                       # relit les Parquet au plus 1 fois / minute
def charger():
    return fx.load()

d = charger()
for col, (label, value) in zip(st.columns(5), fx.kpis(d).items()):
    col.metric(label, value)                 # tuiles KPI
onglets = st.tabs(["Activité", "Stations & skew", "Pipeline & Spark", "Streaming"])
with onglets[0]:
    c1, c2 = st.columns(2)
    c1.plotly_chart(fx.fig_daily(d), use_container_width=True)     # barres trajets/jour
    c2.plotly_chart(fx.fig_revenue(d), use_container_width=True)   # CA/jour (graphique séparé : jamais 2 axes Y)
    st.plotly_chart(fx.fig_heatmap(d), use_container_width=True)   # jour x heure
with onglets[1]: ...   # top 12 stations (S00 en orange) + mix usagers x vélo + table
with onglets[2]: ...   # durées des runs Spark (lues dans ./spark-events) + logs/published.log + logs/alerts.log
with onglets[3]: ...   # fenêtres fermées par le watermark (exercice 6)
```

```bash
streamlit run dashboard/app.py            # → http://localhost:8501
python dashboard/export_html.py           # → dashboard/rapport_kpi.html (plotly.js embarqué : marche hors-ligne)
```

**Capture d'écran textuelle des KPI attendus** :

```
🚲 VéloCité — Trafic vélo urbain (semaine du 02/11/2026)
┌────────────────┬──────────────────────┬────────────────┬────────────┬─────────────────────────┐
│ Trajets (7 j)  │ Chiffre d'affaires   │ Durée moyenne  │ Part VAE   │ Part station S00 (skew) │
│   333 312      │   448 891 €          │   14.0 min     │   40.1 %   │   35.1%                 │
└────────────────┴──────────────────────┴────────────────┴────────────┴─────────────────────────┘
[Activité]
  Trajets/jour : lun 51 584 · mar 51 560 · mer 51 593 · jeu 51 605 · ven 51 603 · sam 37 695 · dim 37 672
  CA/jour (€)  : 69 243 · 69 581 · 69 330 · 69 708 · 69 808 · 50 284 · 50 937
  Heatmap      : 2 pointes nettes 8 h et 18 h, nuit (0-5 h) quasi vide
[Stations & skew]
  S00 Gare Centrale 116 851 ████████████████████████████████████  (orange)
  S01 Hôtel de Ville 24 344 ███████
  S02 Université     15 867 █████
  Mix : abonné/mécanique ≈ 140 k · abonné/VAE ≈ 94 k · occasionnel/mécanique ≈ 60 k · occasionnel/VAE ≈ 40 k
[Streaming] 10:00-10:05 → 3 · 10:05-10:10 → 2 · 10:15-10:20 → 1
```

> ### Validation Étape 6
> ```bash
> curl -s localhost:8501/_stcore/health                    # → ok
> python -c "from streamlit.testing.v1 import AppTest; at=AppTest.from_file('dashboard/app.py', default_timeout=60).run(); print(len(at.exception), [m.value for m in at.metric])"
> ```
> Attendu : `0 ['333 312', '448 891 €', '14.0 min', '40.1 %', '35.1%']`

> **Variante Grafana/Prometheus ?** Non retenue : Prometheus mesure des *métriques techniques* (le `PrometheusServlet` de Spark expose `/metrics/prometheus` sur :4040), pas des KPI métier stockés en Parquet ; il faudrait en plus un datasource SQL. Streamlit couvre les deux besoins en un seul fichier Python.

---

## Étape 7 — 5 questions d'entretien (avec corrigés)

**Q1. Différence entre ordonnanceur et orchestrateur ? Donnez les deux « DAG » de VéloCité.**
L'**ordonnanceur** décide *où et quand* une tâche tourne avec quelles ressources (YARN, K8s, et à l'intérieur d'un job le DAG Scheduler de Spark : 1 partition = 1 tâche placée sur un slot, de préférence NODE_LOCAL). L'**orchestrateur** décide de l'*ordre des jobs*, des retries, de l'heure, des alertes (Airflow, cron). VéloCité a un DAG **interne** par job Spark (stages séparés par les `Exchange`, ex. 2 shuffles dans l'exercice 3.1) et un DAG **externe** Airflow `extract_clean >> curate >> quality_gate >> build_marts >> publish`.

**Q2. Un job a 200 tâches de 30 ms après un `groupBy` sur 300 000 lignes. Diagnostic et correction ?**
C'est la valeur par défaut de `spark.sql.shuffle.partitions` = 200 : l'overhead d'ordonnancement domine le calcul (exercice 3.D : 200 partitions ≈ 4 × plus lent que 16 sans AQE). Correction : dimensionner ≈ 2–4 × le nombre de cœurs, ou activer **AQE** (`spark.sql.adaptive.enabled=true`), qui fusionne les partitions de sortie trop petites (200 → 1 dans le TP).

**Q3. La station Gare Centrale porte 35 % des trajets et un stage traîne. Speculation ou salting ?**
**Salting** (ou AQE skew join pour une jointure). La lenteur vient d'une **clé** (donnée déséquilibrée), pas d'une machine : la copie spéculative recevrait exactement la même partition géante et serait aussi lente. La speculative execution ne corrige que les stragglers *matériels* (disque lent, nœud chargé) — exercice 5.2 : 15,5 s → 2,3 s.

**Q4. Comment rendre le pipeline nightly rejouable et exactly-once ? Que fait un backfill ?**
Checkpoints entre étapes (stage, curated), jobs paramétrés par `--date`, sink **idempotent** : `mode("overwrite")` + `partitionBy` + `partitionOverwriteMode=dynamic` → rejouer le 04/11 remplace seulement `date=2026-11-04` (le total reste 333 312). QA bloquant avant publication. Le **backfill** (`airflow dags backfill -s 2026-11-02 -e 2026-11-09 velocite_nightly`) crée un run par date logique manquante, chacun recevant son `{{ ds }}`.

**Q5. Qu'est-ce qu'un watermark et que devient un événement en retard de 14 min avec `withWatermark("event_time","10 minutes")` ?**
Un contrat de synchronisation en streaming : watermark = max(event_time vu) − 10 min. Une fenêtre est finalisée (et émise en mode `append`) quand le watermark dépasse sa fin. Dans l'exercice 6, après l'événement de 10:17, watermark = 10:07 : l'événement de 10:03 (fenêtre 10:00–10:05 déjà fermée) est **ignoré** (`numRowsDroppedByWatermark = 1`) ; celui de 10:09 est **accepté**. Le `checkpointLocation` conserve offsets et état : la requête redémarrée reprend sans doublon.

---

## Troubleshooting

| Symptôme | Cause | Correction |
|---|---|---|
| `JAVA_GATEWAY_EXITED` / `Java gateway process exited` | Java absent ou mauvaise version | `java -version` ; installez OpenJDK 17 ; `export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))` |
| `UnsupportedClassVersionError` ou erreurs `cloudpickle` | Python 3.13 / Java 8 avec Spark 3.5 | utilisez **Python 3.11** et Java 17 |
| `Python worker exited unexpectedly` / mauvais python côté exécuteur | `PYSPARK_PYTHON` ≠ venv | `export PYSPARK_PYTHON=$(which python)` (déjà fait par `start_cluster.sh`) |
| `Address already in use :4040` | un autre job Spark tourne | normal : Spark prend 4041, 4042… ; regardez les logs |
| `TypeError: unsupported operand type(s) for \|: 'type' and 'NoneType'` | Python < 3.10 | passez en Python 3.10+ |
| `java.lang.OutOfMemoryError` | RAM insuffisante | `export SPARK_DRIVER_MEMORY=1g` et fermez les autres apps |
| Exercice 5.2 : speculation sans effet | mode `local[*]` (speculation désactivée) ou 2 exécuteurs sur le même hôte | lancez `bash cluster/start_cluster.sh` ; macOS : alias `lo0` 127.0.0.2/3 |
| `Workers enregistrés : 0/2` | ports 7077/8081 occupés ou alias loopback manquant (macOS) | `lsof -i :7077` ; `bash cluster/stop_cluster.sh` puis relancez ; lisez `.cluster/logs/` |
| `flock: command not found` (macOS) | flock absent | `brew install flock` |
| cron ne lance rien | PATH réduit, chemins relatifs | chemins **absolus** dans la crontab ; `PY=` pointe sur `.venv/bin/python` ; `grep CRON /var/log/syslog` |
| Airflow : DAG absent de l'UI | `DAGS_FOLDER` faux ou erreur d'import | `airflow dags list-import-errors` ; vérifiez `AIRFLOW__CORE__DAGS_FOLDER` |
| Airflow : `ModuleNotFoundError: pyspark` dans une tâche | `VELOCITE_PYTHON` pointe sur le python d'Airflow | `export VELOCITE_PYTHON=$PWD/.venv/bin/python` (4.B) |
| Backfill ne traite pas le dernier jour | borne `-e` exclusive avec un schedule à 02:00 | `-e` = jour suivant (`-e 2026-11-09` pour finir au 08/11) |
| Docker : `Permission denied` sur `data/` | uid du conteneur ≠ uid hôte | `echo "AIRFLOW_UID=$(id -u)" > .env` puis `docker compose up -d --force-recreate` |
| Docker : conteneur `unhealthy` / OOM | < 4 Go alloués à Docker | augmentez la RAM Docker ; `SPARK_DRIVER_MEMORY=1g` |
| Streamlit : « Marts introuvables » | pipeline non exécuté | `python jobs/04_marts.py` |
| Streaming : aucune fenêtre émise | `outputMode("append")` : une fenêtre n'est émise qu'après le passage du watermark | normal pour la dernière fenêtre ; envoyez un événement plus récent |
| Streaming : exception au redémarrage | schéma/requête modifiés avec le même checkpoint | supprimez `data/stream/checkpoint` (le script le fait) |

---

## Annexes

### A. Clés de configuration utilisées

| Clé | Valeur TP | Défaut | Chapitre | Rôle |
|---|---|---|---|---|
| `spark.master` | `local[4]` / `spark://127.0.0.1:7077` | — | 2, 5 | 4 slots reproductibles / mini-cluster |
| `spark.sql.shuffle.partitions` | 16 | 200 | 3 | partitions après shuffle |
| `spark.sql.adaptive.enabled` | true | true | 1, 3 | AQE |
| `spark.sql.adaptive.skewJoin.enabled` | true | true | 3 | découpe des partitions skewées |
| `spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes` | 256KB (ex. 3.F) | 256MB | 3 | seuil de skew |
| `spark.sql.adaptive.advisoryPartitionSizeInBytes` | 128KB (ex. 3.F) | 64MB | 3 | taille cible AQE |
| `spark.sql.autoBroadcastJoinThreshold` | -1 (ex. 3.F) | 10MB | 3 | interdit le broadcast |
| `spark.sql.files.maxPartitionBytes` | 128m / 1m | 128m | 3 | découpage à la lecture |
| `spark.sql.sources.partitionOverwriteMode` | dynamic | static | 4, 5 | sink idempotent par partition |
| `spark.scheduler.mode` | FIFO / FAIR | FIFO | 2 | ordonnanceur interne |
| `spark.scheduler.allocation.file` | conf/fairscheduler.xml | — | 2 | pools FAIR |
| `spark.speculation` (+ `.multiplier` 1.5, `.quantile` 0.75) | false / true | false | 5 | copies des tâches tardives |
| `spark.eventLog.enabled` / `.dir` | true / ./spark-events | false | 5 | History Server |
| `spark.yarn.queue` | etl (sur YARN) | default | 2 | file Capacity/Fair |

### B. Commandes de vérification

```bash
python -c "import pyspark; print(pyspark.__version__)"                       # 3.5.10
find data/landing -name '*.csv' | wc -l                                       # 168
find data/curated/trips -name '*.parquet' | wc -l                             # 7
python -c "import pandas as pd; print(pd.read_parquet('data/curated/trips').shape[0])"   # 333312
ls data/marts                                                                 # hourly kpi_daily stations user_mix
cat logs/alerts.log logs/published.log
curl -s localhost:4040/api/v1/applications | head -c 300                     # Spark UI (job en cours)
airflow dags list-runs -d velocite_nightly                                    # historique des runs
bash scripts/check_all.sh                                                     # validation globale
```

`scripts/check_all.sh` rejoue tout le TP et affiche `PASS`/`FAIL` par étape (dernière ligne attendue : `Résultat : 14 PASS / 0 FAIL`).

### C. Checklist de validation finale

- [ ] `java -version` = 17 (ou 21), `python --version` = 3.11, `pyspark` 3.5.10
- [ ] 168 fichiers landing, 339 360 lignes brutes, 333 312 lignes propres
- [ ] `QA OK : 333312 lignes` et rejeu d'une date sans doublon
- [ ] Ex.1 : 0 job lancé par les transformations, 2 `Exchange` dans le plan
- [ ] Ex.2 : latence BI FIFO ≥ 3 × FAIR
- [ ] Ex.3 : 6 → 168 partitions, `[4, 16, 1]` tâches, 200 → 1 tâche avec AQE, ratio skew 10,8 → 2,0, `SortMergeJoin(skew=true)`, 168 → 7 fichiers
- [ ] cron : 2e lancement `[SKIP]` grâce au verrou
- [ ] Airflow : run OK, run KO avec alerte, backfill de 7 jours
- [ ] Ex.5 : shuffle barrier OK, speculation 15,5 s → ~2,3 s, barrier mode OK
- [ ] Ex.6 : fenêtres 3 / 2 / 1 et 1 ligne jetée par le watermark
- [ ] Dashboard : 5 KPI conformes, rapport HTML ouvrable hors-ligne

### D. Tableau récapitulatif

| Étape | Fichier | Commande | Sortie attendue |
|---|---|---|---|
| 0 Setup | `requirements.txt`, `common/spark_utils.py` | `pip install -r requirements.txt` | `3.5.10 1.40.2 5.24.1`, `defaultParallelism = 4` |
| 1 Génération | `jobs/00_generate_data.py` | `python jobs/00_generate_data.py` | `339 360` lignes, `168` fichiers, S00 `34.9%` |
| 2.1 Extract (Ch.4) | `jobs/01_extract_clean.py` | `python jobs/01_extract_clean.py` | `brut=339360 \| propre=333312 \| rejetées=6048` |
| 2.2 Curated (Ch.3.4) | `jobs/02_curate.py` | `python jobs/02_curate.py` | `7 fichier(s) parquet` |
| 2.3 QA (Ch.4) | `jobs/03_quality.py` | `python jobs/03_quality.py` | `QA OK : 333312 lignes` |
| 2.4 Marts | `jobs/04_marts.py` | `python jobs/04_marts.py` | 7 / 168 / 40 / 4 lignes |
| 3.1 Lazy (Ch.1) | `exercises/ex1_lazy_dag.py` | `python exercises/ex1_lazy_dag.py` | `jobs supplémentaires : 0`, `2` Exchange |
| 3.2 FIFO/FAIR (Ch.2) | `exercises/ex2_scheduling.py` | `python exercises/ex2_scheduling.py` | BI ~13,6 s → ~1,9 s |
| 3.3 Répartition (Ch.3) | `exercises/ex3_partitioning.py` | `python exercises/ex3_partitioning.py` | `[4, 16, 1]`, ratio `10.8 → 2.0`, `skew=true` |
| 4.A cron (Ch.4.4) | `orchestration/cron/velocite_nightly.sh` | `./…/velocite_nightly.sh 2026-11-05` | `[DONE]` / `[SKIP]` (code 75) |
| 4.B Airflow (Ch.4.3) | `orchestration/dags/velocite_nightly.py` | `airflow dags test velocite_nightly 2026-11-03` | `state=success` |
| 4.B Backfill | idem | `airflow dags backfill -s 2026-11-02 -e 2026-11-09 velocite_nightly` | 7 runs `backfill__…` |
| 4.C Docker | `Dockerfile`, `docker-compose.yml` | `docker compose up -d --build` | conteneur `healthy`, UI :8080 |
| 5.1 Shuffle barrier (Ch.5.1) | `exercises/ex5_sync.py` | `python exercises/ex5_sync.py barrier` | `SHUFFLE BARRIER (OK)` |
| 5.2 Speculation (Ch.5.2) | `cluster/*.sh`, `ex5_sync.py` | `bash cluster/start_cluster.sh && python exercises/ex5_sync.py speculation` | `15.5s` → `2.3s`, tentative n°1 |
| 5.3 Barrier mode (Ch.5.3) | `exercises/ex5_sync.py` | `python exercises/ex5_sync.py barrier-mode` | `dernière arrivée : OK` |
| 5.4 Watermark (Ch.5.5) | `exercises/ex6_streaming_watermark.py` | `python exercises/ex6_streaming_watermark.py` | fenêtres `3 / 2 / 1`, `1` jetée |
| 5.5 History Server | `scripts/history_server.sh` | `bash scripts/history_server.sh` | UI :18080 |
| 6 Dashboard | `dashboard/app.py`, `export_html.py` | `streamlit run dashboard/app.py` | KPI `333 312 · 448 891 € · 14.0 min · 40.1 % · 35.1%` |
| Global | `scripts/check_all.sh` | `bash scripts/check_all.sh` | `14 PASS / 0 FAIL` |

*Les durées (secondes) dépendent de la machine ; les volumes, nombres de partitions/tâches et résultats métier sont déterministes.*
