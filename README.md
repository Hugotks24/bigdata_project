# Les modèles d'IA les plus téléchargés sont-ils vraiment « ouverts » ?

**Auteurs :** TSANG Hugo, THOUMYRE Axel, GOURHANT Cédric (ING5 APP Data/IA, groupe 2)

**Prérequis :** service VSCode-pyspark d'Onyxia (mémoire : 3800 Mi maximum, 400 Mi garantis) avec accès S3 et droit de créer des Jobs (`kubectl auth can-i create jobs`) ; Python 3.13 et [uv](https://docs.astral.sh/uv/).

**Jeu de données :** métadonnées des modèles les plus téléchargés du Hugging Face Hub, https://huggingface.co/api/models. Aucune licence explicite pour ces métadonnées ([conditions d'utilisation](https://huggingface.co/terms-of-service)). Téléchargé le 30 novembre 2026 à 14:23 UTC par le Job Kubernetes : 1 749 196 octets (1,75 Mo), 3 000 modèles en 3 fichiers JSON.

**Problématique :** parmi les 3 000 modèles du Hub les plus téléchargés sur 30 jours, quelle part a une licence permissive, restrictive ou absente ? Comment cette répartition varie-t-elle selon la tâche et l'année de création ?

**Chemins S3** (`<namespace>` = nom du bucket ; référence `user-a-thoumyre-ece`, captures `evidence/01` à `05` issues de l'instantané du 30/11/2026) :
bronze `s3://<namespace>/hf-models/bronze/ingest_date=AAAA-MM-JJ/` · silver `.../hf-models/silver/` · gold `.../hf-models/gold/` · copies des mesures, hors bronze, `.../hf-models/benchmark/`

## Reproduction
Dans un terminal du service, à la racine du dépôt cloné dans `~/work`. Le mot de passe de VS Code est la ligne `password` du bloc `security` dans « Valeurs de Helm » du service. Si S3 renvoie `AccessDenied`, ouvrir une fois l'explorateur de fichiers d'Onyxia, qui crée le bucket.

```bash
# 1. Ingestion (bronze) : dans le terminal, ou dans un Job Kubernetes (ConfigMap + Secret temporaire, rien n'est commité)
uv run src/ingest.py                 # reprise après un échec d'envoi : --upload-only --date AAAA-MM-JJ
bash k8s/run-ingest.sh               # le même script, via k8s/ingest-job.yaml

# 2. Silver et gold (dbt + DuckDB), construits et testés
mkdir -p data
uv run --no-project --with dbt-duckdb==1.11.1 --with duckdb==2.0.1 \
  dbt build --project-dir src/dbt --profiles-dir src/dbt --target onyxia

# 3. Vérification indépendante : Spark recompte modèles et téléchargements depuis bronze
python src/verify_spark.py --target onyxia

# 4. Mesures DuckDB/Spark et JSON/Parquet, x1 et x100, 5 essais (3,8 Go de mémoire nécessaires)
pip install duckdb==2.0.1 boto3 && python src/benchmark.py

# 5. Figures du rapport, écrites dans data/figures/
uv run src/plots.py --target onyxia

# Tests unitaires de l'ingestion (sans réseau ni S3)
python -m unittest discover -s src/tests -v
```

Les étapes 3 et 4 utilisent `python` et non `uv run` : elles s'appuient sur le PySpark de l'image, accordé aux bibliothèques Spark installées. Sans `--target onyxia`, les étapes 2, 3 et 5 lisent et écrivent dans `data/`. Si les identifiants S3 ont expiré, redémarrer le service puis relancer l'étape (dbt reconstruit tout).

Une nouvelle extraction donne des chiffres différents (téléchargements sur 30 jours glissants). Exécution de contrôle depuis ce README seul (`evidence/07`, namespace `user-c-gourhant-ece`, 2 décembre 2026) : vérification Spark OK, au plus 0,27 point d'écart par catégorie avec la référence.
