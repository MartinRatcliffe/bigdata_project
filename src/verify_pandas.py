"""Vérification indépendante d'un résultat gold, avec pandas uniquement.
 
On repart des 30 CSV bruts (bronze) sur S3, sans Spark ni DuckDB, et on recalcule :
  1. home_advantage_by_season : nombre de matchs, % victoires domicile / nuls / extérieur,
     écart de buts moyen et probabilité Bet365 de victoire à domicile, par ligue et saison ;
  2. la table de calibration des cotes (calibration.parquet ou odds_calibration.parquet).
Puis on compare chaque chiffre à la table gold lue sur S3 et on affiche OK ou ÉCART.
 
Lancer (après avoir chargé les identifiants S3, voir README) :
    python src/verify_pandas.py
Plan B, si la lecture S3 directe échoue : copier raw/ et gold/ en local avec `aws s3 cp`, puis
    python src/verify_pandas.py --local /tmp/verify
"""
import argparse
import csv
import io
import math
import os
import sys
from datetime import datetime
 
import pandas as pd
import pyarrow.parquet as pq
from pyarrow import fs
 
SEASONS = ["1516", "1617", "1718", "1819", "1920", "2021", "2122", "2223", "2324", "2425"]
LEAGUES = {"E0": "Premier League", "F1": "Ligue 1", "SP1": "La Liga"}
COLS = ["Date", "HomeTeam", "AwayTeam", "FTHG", "FTAG", "FTR", "B365H", "B365D", "B365A"]
 
 
# ---------------------------------------------------------------------------
# Accès aux fichiers : S3 (pyarrow, sans boto3 ni s3fs) ou dossier local
# ---------------------------------------------------------------------------
def open_storage(local_dir, bucket):
    """Renvoie (système de fichiers, préfixe) pour lire raw/ et gold/."""
    if local_dir:
        return fs.LocalFileSystem(), os.path.abspath(local_dir)
    endpoint = os.environ.get("AWS_S3_ENDPOINT", "s3.seaweedfs.adm.adaltas.cloud")
    scheme = "https"
    if "://" in endpoint:
        scheme, endpoint = endpoint.split("://", 1)
    s3 = fs.S3FileSystem(
        access_key=os.environ.get("AWS_ACCESS_KEY_ID"),
        secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY"),
        session_token=os.environ.get("AWS_SESSION_TOKEN") or None,
        endpoint_override=endpoint,
        scheme=scheme,
        region=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    )
    return s3, bucket
 
 
def read_bytes(filesystem, path):
    with filesystem.open_input_stream(path) as f:
        return f.read()
 
 
def exists(filesystem, path):
    return filesystem.get_file_info(path).type == fs.FileType.File
 
 
# ---------------------------------------------------------------------------
# 1. Bronze -> matchs propres, réécrit en pandas (même règles que silver.py)
# ---------------------------------------------------------------------------
def read_raw_csv(data):
    """Lit un CSV football-data avec le module csv : certaines lignes ont plus ou moins de
    champs que l'en-tête, on les complète ou on les coupe (comme le mode PERMISSIVE de Spark)."""
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("latin-1")
    rows = list(csv.reader(io.StringIO(text)))
    header = rows[0]
    width = len(header)
    body = [(r + [""] * width)[:width] for r in rows[1:]]
    df = pd.DataFrame(body, columns=header)
    return df[COLS].replace("", pd.NA)
 
 
def parse_date(s):
    """Deux formats : 15/08/2015 et 15/08/15."""
    if pd.isna(s):
        return pd.NaT
    for fmt in ("%d/%m/%Y", "%d/%m/%y"):
        try:
            return datetime.strptime(s.strip(), fmt).date()
        except ValueError:
            pass
    return pd.NaT
 
 
def load_matches(filesystem, prefix):
    frames = []
    for season in SEASONS:
        for code, name in LEAGUES.items():
            path = f"{prefix}/raw/football-data/{season}_{code}.csv"
            df = read_raw_csv(read_bytes(filesystem, path))
            df["season"] = f"20{season[:2]}-{season[2:]}"
            df["league_code"] = code
            df["league"] = name
            frames.append(df)
    raw = pd.concat(frames, ignore_index=True)
    print(f"Lignes brutes lues : {len(raw)}")
 
    m = raw[raw["HomeTeam"].notna()].copy()              # lignes vides
    m["match_date"] = m["Date"].map(parse_date)
    m["home_goals"] = pd.to_numeric(m["FTHG"], errors="coerce")
    m["away_goals"] = pd.to_numeric(m["FTAG"], errors="coerce")
    m["result"] = m["FTR"]
    for col, src in [("odds_home", "B365H"), ("odds_draw", "B365D"), ("odds_away", "B365A")]:
        m[col] = pd.to_numeric(m[src], errors="coerce")
    m = m.drop_duplicates(["league_code", "match_date", "HomeTeam", "AwayTeam"])
    print(f"Matchs après nettoyage : {len(m)}  (dates illisibles : {m['match_date'].isna().sum()}, "
          f"cotes Bet365 manquantes : {m['odds_home'].isna().sum()})")
 
    # Probabilités implicites sans la marge du bookmaker
    inv = 1 / m[["odds_home", "odds_draw", "odds_away"]]
    total = inv.sum(axis=1, skipna=False)
    m["p_home"] = inv["odds_home"] / total
    m["p_draw"] = inv["odds_draw"] / total
    m["p_away"] = inv["odds_away"] / total
    m["home_win"] = (m["result"] == "H").astype(int)
    return m
 
 
# ---------------------------------------------------------------------------
# 2. Recalcul des tables gold
# ---------------------------------------------------------------------------
def season_table(m, prob_col):
    m = m.assign(goal_diff=m["home_goals"] - m["away_goals"])
    g = m.groupby(["league", "season"])
    return pd.DataFrame({
        "matches": g.size(),
        "home_wins": g["home_win"].sum(),
        "home_win_rate": g["home_win"].mean(),
        "draw_rate": g["result"].apply(lambda r: (r == "D").mean()),
        "away_win_rate": g["result"].apply(lambda r: (r == "A").mean()),
        "avg_goal_diff": g["goal_diff"].mean(),
        prob_col: g["p_home"].mean(),
    }).reset_index()
 
 
def calibration_home_only(m):
    """Version calibration.parquet : tranches de 10 % sur la proba domicile."""
    d = m[m["p_home"].notna()].copy()
    d["bin_start"] = (d["p_home"] * 10).apply(math.floor) / 10
    d["sq"] = (d["p_home"] - d["home_win"]) ** 2
    g = d.groupby("bin_start")
    return pd.DataFrame({
        "matches": g.size(),
        "predicted": g["p_home"].mean(),
        "observed": g["home_win"].mean(),
        "gap": g["home_win"].mean() - g["p_home"].mean(),
        "brier": g["sq"].mean(),
    }).reset_index()
 
 
def calibration_three_bets(m):
    """Version odds_calibration.parquet : 3 paris par match (domicile, nul, extérieur)."""
    bets = pd.concat([
        pd.DataFrame({"prob": m["p_home"], "won": (m["result"] == "H").astype(int)}),
        pd.DataFrame({"prob": m["p_draw"], "won": (m["result"] == "D").astype(int)}),
        pd.DataFrame({"prob": m["p_away"], "won": (m["result"] == "A").astype(int)}),
    ]).dropna(subset=["prob"])
    bets["bucket_low"] = (bets["prob"] * 10).apply(math.floor) / 10
    g = bets.groupby("bucket_low")
    return pd.DataFrame({
        "bets": g.size(),
        "predicted_rate": g["prob"].mean(),
        "actual_rate": g["won"].mean(),
        "gap": g["won"].mean() - g["prob"].mean(),
    }).reset_index()
 
 
# ---------------------------------------------------------------------------
# 3. Comparaison avec la table gold
# ---------------------------------------------------------------------------
def compare(name, ours, gold, keys, decimals):
    """Compare chaque colonne de `ours` à `gold`. Les entiers doivent être égaux ;
    les décimaux, arrondis dans gold, doivent être à moins d'un demi-arrondi près."""
    gold = gold.copy()
    for k in keys:  # clés en texte / arrondies pour la jointure
        if ours[k].dtype.kind == "f" or gold[k].dtype.kind == "f":
            ours[k] = ours[k].astype(float).round(1)
            gold[k] = gold[k].astype(float).round(1)
        else:
            ours[k] = ours[k].astype(str)
            gold[k] = gold[k].astype(str)
    merged = ours.merge(gold, on=keys, how="outer", suffixes=("_pandas", "_gold"), indicator=True)
    problems = []
    missing = merged[merged["_merge"] != "both"]
    for _, r in missing.iterrows():
        where = "gold" if r["_merge"] == "left_only" else "pandas"
        problems.append(f"ligne {tuple(r[k] for k in keys)} absente côté {where}")
    both = merged[merged["_merge"] == "both"]
    checked = 0
    for col, dec in decimals.items():
        a, b = both[f"{col}_pandas"].astype(float), both[f"{col}_gold"].astype(float)
        tol = 0 if dec is None else 0.5 * 10 ** -dec + 1e-9
        bad = (a - b).abs() > tol
        checked += len(both)
        for i in both.index[bad]:
            problems.append(f"{tuple(both.at[i, k] for k in keys)} {col} : "
                            f"pandas={a[i]:.6f} gold={b[i]}")
    print(f"\n== {name} : {len(both)} lignes, {checked} valeurs comparées")
    if problems:
        print(f"ÉCART ({len(problems)}) :")
        for p in problems[:30]:
            print("  -", p)
        return False
    print("OK : toutes les valeurs gold sont retrouvées par pandas")
    return True
 
 
def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--local", help="dossier contenant raw/football-data/ et gold/ (plan B)")
    args = parser.parse_args()
 
    bucket = os.environ.get("BUCKET") or os.environ.get("KUBERNETES_NAMESPACE")
    if not bucket and not args.local:
        sys.exit("BUCKET non défini : lancer `export BUCKET=\"$KUBERNETES_NAMESPACE\"`")
    print(f"Vérification pandas {pd.__version__} | namespace {os.environ.get('KUBERNETES_NAMESPACE', '?')}"
          f" | bucket {bucket} | {datetime.now():%Y-%m-%d %H:%M:%S}")
    filesystem, prefix = open_storage(args.local, bucket)
    print(f"Source : {'s3://' if not args.local else ''}{prefix}/raw/football-data/ (30 CSV bruts)")
 
    m = load_matches(filesystem, prefix)
    results = []
 
    # Contrôle 1 : home_advantage_by_season
    gold = pq.read_table(f"{prefix}/gold/home_advantage_by_season.parquet",
                         filesystem=filesystem).to_pandas()
    prob_col = "avg_p_home" if "avg_p_home" in gold.columns else "bookmaker_home_prob"
    ours = season_table(m, prob_col)
    cols = {"matches": None, "home_win_rate": 3, "draw_rate": 3, "away_win_rate": 3,
            "avg_goal_diff": 3, prob_col: 3}
    if "home_wins" in gold.columns:  # colonne présente seulement dans la version du dépôt
        cols["home_wins"] = None
    results.append(compare("home_advantage_by_season", ours,
                           gold[["league", "season"] + list(cols)], ["league", "season"], cols))
    print(f"Total des matchs : pandas={int(ours['matches'].sum())}  gold={int(gold['matches'].sum())}")
 
    # Contrôle 2 : calibration des cotes (selon la version de gold.sql qui a tourné)
    calib = f"{prefix}/gold/calibration.parquet"
    calib3 = f"{prefix}/gold/odds_calibration.parquet"
    if exists(filesystem, calib):
        gold = pq.read_table(calib, filesystem=filesystem).to_pandas()
        results.append(compare("calibration", calibration_home_only(m), gold, ["bin_start"],
                               {"matches": None, "predicted": 3, "observed": 3, "gap": 3,
                                "brier": 4}))
    elif exists(filesystem, calib3):
        gold = pq.read_table(calib3, filesystem=filesystem).to_pandas()
        gold = gold.drop(columns=["bucket_high"], errors="ignore")
        results.append(compare("odds_calibration", calibration_three_bets(m), gold, ["bucket_low"],
                               {"bets": None, "predicted_rate": 3, "actual_rate": 3, "gap": 3}))
    else:
        print("\n(pas de table de calibration trouvée dans gold/, contrôle 2 ignoré)")
 
    print("\nRÉSULTAT :", "OK, gold confirmé par pandas" if all(results) else "ÉCART détecté")
    sys.exit(0 if all(results) else 1)
 
 
if __name__ == "__main__":
    main()
 