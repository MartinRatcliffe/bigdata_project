-- Gold : tables d'analyse calculées à partir de Silver (DuckDB)
-- Lancer avec : duckdb -c ".read src/gold.sql"

CREATE OR REPLACE SECRET onyxia (
  TYPE s3,
  PROVIDER credential_chain,
  REGION 'us-east-1',
  ENDPOINT 's3.seaweedfs.adm.adaltas.cloud',
  URL_STYLE 'path'
);

-- Bucket de l'utilisateur : $BUCKET si défini, sinon son namespace Onyxia (user-xxx)
SET VARIABLE bucket = coalesce(nullif(getenv('BUCKET'), ''), getenv('KUBERNETES_NAMESPACE'));
SET VARIABLE silver = 's3://' || getvariable('bucket') || '/silver/matches/**/*.parquet';
SET VARIABLE out_season = 's3://' || getvariable('bucket') || '/gold/home_advantage_by_season.parquet';
SET VARIABLE out_period = 's3://' || getvariable('bucket') || '/gold/home_advantage_by_period.parquet';
SET VARIABLE out_calib  = 's3://' || getvariable('bucket') || '/gold/calibration.parquet';

-- Périodes à huis clos par ligue (sources dans le rapport)
-- E0  : reprise à huis clos le 17/06/2020 jusqu'à la fin de 2020-21
--       (exceptions : max 2 000 fans dans certains stades en déc. 2020, max 10 000 aux 2 dernières journées)
-- F1  : 2019-20 arrêtée en mars 2020, pas de match à huis clos ; en 2020-21 jauge 5 000 jusqu'au 30/10/2020,
--       puis huis clos jusqu'à la fin de saison
-- SP1 : reprise à huis clos le 11/06/2020 jusqu'à la fin de 2020-21
--       (exception : max 5 000 fans dans certains stades aux 2 dernières journées)
-- fin = 30/06/2021 : entre deux saisons, aucun match ce jour-là, donc toute la saison 2020-21 est incluse
CREATE OR REPLACE TABLE huis_clos AS
SELECT * FROM (VALUES
  ('E0',  DATE '2020-06-17', DATE '2021-06-30'),
  ('F1',  DATE '2020-10-30', DATE '2021-06-30'),
  ('SP1', DATE '2020-06-11', DATE '2021-06-30')
) AS t(league_code, debut, fin);

-- Matchs Silver + période + proba implicite domicile sans la marge du bookmaker
CREATE OR REPLACE TABLE matches AS
SELECT s.*,
       CASE WHEN s.match_date < h.debut THEN 'avant'
            WHEN s.match_date <= h.fin  THEN 'huis_clos'
            ELSE 'apres' END AS period,
       (1 / s.odds_home) / (1 / s.odds_home + 1 / s.odds_draw + 1 / s.odds_away) AS p_home,
       CASE WHEN s.result = 'H' THEN 1 ELSE 0 END AS home_win
FROM read_parquet(getvariable('silver'), hive_partitioning = true) AS s
JOIN huis_clos AS h USING (league_code);

SELECT count(*) AS matches,
       count(*) FILTER (WHERE p_home IS NULL) AS sans_cotes
FROM matches;

-- 1. Avantage du domicile par ligue et saison
CREATE OR REPLACE TABLE home_advantage_by_season AS
SELECT league_code, league, season,
       count(*) AS matches,
       count(*) FILTER (WHERE result = 'H') AS home_wins,
       round(avg(home_win), 3) AS home_win_rate,
       round(avg(CASE WHEN result = 'D' THEN 1 ELSE 0 END), 3) AS draw_rate,
       round(avg(CASE WHEN result = 'A' THEN 1 ELSE 0 END), 3) AS away_win_rate,
       round(avg(home_goals - away_goals), 3) AS avg_goal_diff,
       round(avg(p_home), 3) AS avg_p_home
FROM matches
GROUP BY league_code, league, season
ORDER BY league_code, season;

-- 2. Avantage du domicile par ligue et période (avant / huis clos / après)
CREATE OR REPLACE TABLE home_advantage_by_period AS
SELECT league_code, league, period,
       min(match_date) AS from_date,
       max(match_date) AS to_date,
       count(*) AS matches,
       round(avg(home_win), 3) AS home_win_rate,
       round(avg(CASE WHEN result = 'D' THEN 1 ELSE 0 END), 3) AS draw_rate,
       round(avg(CASE WHEN result = 'A' THEN 1 ELSE 0 END), 3) AS away_win_rate,
       round(avg(home_goals - away_goals), 3) AS avg_goal_diff,
       round(avg(p_home), 3) AS avg_p_home
FROM matches
GROUP BY league_code, league, period
ORDER BY league_code, from_date;

-- 3. Calibration : tranches de 10 % de p_home, prédit vs observé (matchs avec cotes)
CREATE OR REPLACE TABLE calibration AS
SELECT floor(p_home * 10) / 10 AS bin_start,
       count(*) AS matches,
       round(avg(p_home), 3) AS predicted,
       round(avg(home_win), 3) AS observed,
       round(avg(home_win) - avg(p_home), 3) AS gap,
       round(avg(pow(p_home - home_win, 2)), 4) AS brier
FROM matches
WHERE p_home IS NOT NULL
GROUP BY bin_start
ORDER BY bin_start;

-- Écriture sur S3 (parenthèses obligatoires autour de getvariable)
COPY home_advantage_by_season  TO (getvariable('out_season')) (FORMAT parquet);
COPY home_advantage_by_period  TO (getvariable('out_period')) (FORMAT parquet);
COPY calibration               TO (getvariable('out_calib'))  (FORMAT parquet);

-- Affichage
SELECT * FROM home_advantage_by_season;
SELECT * FROM home_advantage_by_period;
SELECT * FROM calibration;
