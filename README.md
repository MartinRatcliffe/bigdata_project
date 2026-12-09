# Home advantage and bookmaker calibration in European football

## Authors
- Martin Ratcliffe
- Pablo Gatsis

## Prerequisites
- Onyxia `vscode-pyspark` service (provides `aws` CLI, DuckDB CLI, Spark 4, Python 3); default resources are enough (dataset is 4 MiB, silver runs in ~1 min)
- Python packages for the verification: `pip install pandas pyarrow` (already present on the image)
- S3 credentials loaded automatically from the Onyxia `AWS_*` environment variables (no secret in this repository)
- If credentials expired: Onyxia → My Account → S3 Profile → Renew tokens, then `export` the 3 `AWS_*` values in the terminal (or restart the service)

## Dataset
| | |
|---|---|
| Name | Football results and betting odds (football-data.co.uk) |
| URL | https://www.football-data.co.uk/data.php |
| Licence | No formal licence. Site terms: free for private individuals, not for commercial use or data-training products using bots/scrapers/AI. Used here for a non-commercial student project; files downloaded once (checked 2026-11-26). |
| Download date | 2026-11-26 |
| Scope | Premier League (E0), Ligue 1 (F1), La Liga (SP1), seasons 2015-16 to 2024-25 |
| Size | 30 CSV files, 4.0 MiB, 11,151 matches |

## Research question
Has home advantage in the Premier League, Ligue 1 and La Liga changed since 2015, especially during the matches played without spectators?
Do bookmakers' odds price it correctly: does a team given a 60% implied probability actually win about 60% of the time?
We compare actual home win rates with odds-implied probabilities over 10 seasons.

## S3 paths
Each member runs the pipeline in their own Onyxia bucket (`$BUCKET`, default `$KUBERNETES_NAMESPACE`), with the same prefixes:

| Layer | Martin | Pablo | Format |
|---|---|---|---|
| Bronze (raw, unmodified) | `s3://user-m-ratcliffe-ece/raw/football-data/` | `s3://user-p-gatsis-ece/raw/football-data/` | 30 CSV |
| Silver (cleaned, merged) | `s3://user-m-ratcliffe-ece/silver/matches/` | `s3://user-p-gatsis-ece/silver/matches/` | Parquet, partitioned by `league_code` |
| Gold (analysis tables) | `s3://user-m-ratcliffe-ece/gold/` | `s3://user-p-gatsis-ece/gold/` | 3 Parquet: `home_advantage_by_season`, `home_advantage_by_period`, `calibration` |

## Reproduction
```bash
# 0. S3 access: reload valid credentials (needed if the service is old) and use your own bucket
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN
eval "$(aws configure export-credentials --profile default --format env)"
export BUCKET="$KUBERNETES_NAMESPACE"

# 1. Bronze: download, upload unchanged, check quality
bash src/download.sh
bash src/upload_s3.sh
duckdb -c ".read src/quality_checks.sql"

# 2. Silver: clean and merge with Spark
python src/silver.py

# 3. Gold: build the 3 analysis tables with DuckDB SQL, written to S3
duckdb -c ".read src/gold.sql"

# 4. Independent verification: recompute gold from the raw CSVs with pandas
python src/verify_pandas.py 2>&1 | tee evidence/verify_run.log   # expect "RÉSULTAT : OK"
```
