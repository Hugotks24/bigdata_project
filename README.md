# Les modèles d'IA les plus téléchargés sont-ils vraiment « ouverts » ?

## Auteurs
- TSANG Hugo
- THOUMYRE Axel

ING5 APP Data/IA, groupe 2

## Prérequis
- Un compte Onyxia avec un service VS Code et l'accès à S3
- Python 3.13 et [uv](https://docs.astral.sh/uv/)

## Jeu de données
- **Nom :** métadonnées des modèles les plus téléchargés du Hugging Face Hub
- **URL :** https://huggingface.co/api/models
- **Licence :** aucune licence explicite pour les métadonnées de l'API ([conditions d'utilisation](https://huggingface.co/terms-of-service))
- **Date de téléchargement :** 26 novembre 2026
- **Taille :** 1 751 491 octets (1,75 Mo), 3 000 modèles en 3 fichiers JSON

## Problématique
Parmi les 3 000 modèles du Hugging Face Hub les plus téléchargés sur 30 jours, quelle part a une licence permissive, restrictive ou absente ?
Comment cette répartition varie-t-elle selon la tâche et l'année de création ?

## Chemins S3
Namespace de référence (`<namespace>`, aussi le nom du bucket) : `user-h-tsangkingsang-ece`.

- Données brutes : `s3://<namespace>/hf-models/bronze/ingest_date=AAAA-MM-JJ/`
- Données traitées : `s3://<namespace>/hf-models/silver/` et `s3://<namespace>/hf-models/gold/`

## Reproduction
Dans un terminal VS Code sur Onyxia, à la racine du dépôt :

```bash
uv run src/ingest.py
```

Le script extrait un instantané, l'écrit dans `data/raw/` puis l'envoie sur S3.

**Reprise :** si l'envoi échoue (identifiants S3 expirés, par exemple), relancer sans nouvelle extraction :

```bash
uv run src/ingest.py --upload-only --date AAAA-MM-JJ
```

Construire et tester les couches silver (`stg_models`) et gold (licences : vue d'ensemble, par tâche, par année, sans l'auteur dominant) :

```bash
uv run --no-project --with dbt-duckdb==1.11.1 --with duckdb==2.0.1 \
  dbt build --project-dir src/dbt --profiles-dir src/dbt --target onyxia
```

Sans `--target onyxia`, la même commande lit `data/raw/` et écrit dans `data/`. Si les identifiants S3 ont expiré, les renouveler puis relancer la commande (les modèles sont reconstruits entièrement).

Une nouvelle extraction donne des chiffres différents : les téléchargements du Hub évoluent chaque jour.
