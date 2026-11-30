import os
from functools import reduce
from pyspark.sql import SparkSession, functions as F

bucket = os.environ.get("BUCKET") or os.environ["KUBERNETES_NAMESPACE"]
base = f"s3a://{bucket}"

spark = (SparkSession.builder.appName("football-silver")
    .config("spark.hadoop.fs.s3a.endpoint", "https://" + os.environ["AWS_S3_ENDPOINT"])
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
    .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
    .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
    .config("spark.hadoop.fs.s3a.session.token", os.environ["AWS_SESSION_TOKEN"])
    .getOrCreate())

seasons = ["1516","1617","1718","1819","1920","2021","2122","2223","2324","2425"]
leagues = ["E0", "F1", "SP1"]

# Un fichier à la fois : les colonnes changent selon les saisons
dfs = [spark.read.option("header", True)
         .csv(f"{base}/raw/football-data/{s}_{l}.csv")
         .withColumn("season", F.lit(s)).withColumn("league", F.lit(l))
       for s in seasons for l in leagues]
raw = reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), dfs)

odds = lambda c: F.coalesce(F.col(f"Avg{c}"), F.col(f"BbAv{c}")).cast("double")

df = (raw.filter(F.col("HomeTeam").isNotNull())                       # lignes vides
  .withColumn("match_date", F.when(F.length("Date") == 8, F.to_date("Date", "dd/MM/yy"))
                             .otherwise(F.to_date("Date", "dd/MM/yyyy")))  # 2 formats
  .withColumn("odd_h", odds("H")).withColumn("odd_d", odds("D")).withColumn("odd_a", odds("A"))
  .withColumn("overround", 1/F.col("odd_h") + 1/F.col("odd_d") + 1/F.col("odd_a"))
  .withColumn("p_home", (1/F.col("odd_h")) / F.col("overround"))     # marge bookmaker retirée
  .withColumn("no_fans", F.col("match_date").between("2020-06-01", "2021-05-31"))
  .select("league", "season", "match_date", "HomeTeam", "AwayTeam",
          F.col("FTHG").cast("int"), F.col("FTAG").cast("int"), "FTR",
          "odd_h", "odd_d", "odd_a", "overround", "p_home", "no_fans")
  .dropDuplicates(["league", "match_date", "HomeTeam", "AwayTeam"]))

df.write.mode("overwrite").partitionBy("league", "season").parquet(f"{base}/silver/matches/")
print("silver rows:", df.count())