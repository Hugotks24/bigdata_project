# Les modèles d'IA les plus téléchargés sont-ils vraiment « ouverts » ?

## Auteurs
- TSANG Hugo
- THOUMYRE Axel
- GOURHANT Cédric

ING5 APP Data/IA, groupe 2

## Prérequis
- Un compte Onyxia avec un service VSCode-pyspark, l'accès à S3 et le droit de créer des Jobs (`kubectl auth can-i create jobs`)
- Python 3.13 et [uv](https://docs.astral.sh/uv/)

## Jeu de données
- **Nom :** métadonnées des modèles les plus téléchargés du Hugging Face Hub
- **URL :** https://huggingface.co/api/models
- **Licence :** aucune licence explicite pour les métadonnées de l'API ([conditions d'utilisation](https://huggingface.co/terms-of-service))
- **Date de téléchargement :** 30 novembre 2026 (14:23 UTC, par le Job Kubernetes)
- **Taille :** 1 749 196 octets (1,75 Mo), 3 000 modèles en 3 fichiers JSON

## Problématique
Parmi les 3 000 modèles du Hugging Face Hub les plus téléchargés sur 30 jours, quelle part a une licence permissive, restrictive ou absente ?
Comment cette répartition varie-t-elle selon la tâche et l'année de création ?

## Chemins S3
Namespace de référence (`<namespace>`, aussi le nom du bucket) : `user-a-thoumyre-ece`. Les captures `evidence/01` à `05` viennent toutes de l'instantané du 30 novembre 2026.

- Données brutes : `s3://<namespace>/hf-models/bronze/ingest_date=AAAA-MM-JJ/`
- Données traitées : `s3://<namespace>/hf-models/silver/` et `s3://<namespace>/hf-models/gold/`
- Copies pour les mesures (hors bronze) : `s3://<namespace>/hf-models/benchmark/`

## Reproduction
Dans un terminal du service VSCode-pyspark sur Onyxia (mémoire : 3800 Mi maximum, 400 Mi garantis), à la racine du dépôt cloné dans `~/work`. VS Code demande le mot de passe du service : ligne `password` du bloc `security` dans « Valeurs de Helm » du service, pas celui du compte Onyxia. Si l'envoi vers S3 renvoie `AccessDenied`, le bucket n'existe pas encore : ouvrir l'explorateur de fichiers d'Onyxia, qui le crée.

**1. Ingestion (bronze)**, depuis le terminal ou comme Job Kubernetes dans le namespace :

```bash
uv run src/ingest.py
bash k8s/run-ingest.sh   # le même script dans un Job (k8s/ingest-job.yaml)
```

Le script extrait un instantané, l'écrit dans `data/raw/` puis l'envoie sur S3. `k8s/run-ingest.sh` fournit le script par un ConfigMap et les identifiants S3 par un Secret, créé pour l'exécution puis supprimé : aucun n'est commité.

**Reprise :** si l'envoi échoue (identifiants S3 expirés, par exemple), relancer sans nouvelle extraction :

```bash
uv run src/ingest.py --upload-only --date AAAA-MM-JJ
```

**2. Silver et gold**, construits et testés (licences : vue d'ensemble, par tâche, par année, sans l'auteur dominant) :

```bash
mkdir -p data   # fichier de travail de dbt ; absent d'un clone neuf quand l'ingestion passe par le Job
uv run --no-project --with dbt-duckdb==1.11.1 --with duckdb==2.0.1 \
  dbt build --project-dir src/dbt --profiles-dir src/dbt --target onyxia
```

Sans `--target onyxia`, la même commande lit `data/raw/` et écrit dans `data/`. Si les identifiants S3 ont expiré, les renouveler puis relancer la commande (les modèles sont reconstruits entièrement).

**3. Vérification indépendante** : Spark recompte les modèles par catégorie de licence à partir de bronze et échoue si le résultat diffère de `gold_license_overview` :

```bash
python src/verify_spark.py --target onyxia
```

**4. Mesures** : DuckDB contre Spark, JSON contre Parquet, sur l'instantané et sur une copie 100 fois plus grande, 5 essais chacune. Prévoir au moins 3,8 Go de mémoire pour le service : avec 2 Go, Spark fait redémarrer le conteneur.

```bash
pip install duckdb==2.0.1 boto3
python src/benchmark.py
```

**5. Figures du rapport** : catégories de licence par année de création et par tâche (au moins 40 modèles), lues dans gold avec DuckDB et écrites dans `data/figures/` :

```bash
uv run src/plots.py --target onyxia
```

Une nouvelle extraction donne des chiffres différents : les téléchargements du Hub évoluent chaque jour. Exécution de contrôle (`evidence/07`, namespace `user-c-gourhant-ece`, 2 décembre 2026, depuis ce README seul) : vérification Spark OK, au plus 0,27 point d'écart par catégorie avec la référence.
