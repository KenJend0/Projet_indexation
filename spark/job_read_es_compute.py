"""
Job PySpark - lecture de l'index Elasticsearch via le connecteur
spark-elasticsearch et calculs statistiques sur les matchs.

Usage :
    pip install pyspark
    python job_read_es_compute.py
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ES_INDEX = "football-matches-*"


def create_spark():
    return (
        SparkSession.builder
            .appName("FootballAnalytics")
            .master("local[*]")
            .config(
                "spark.jars.packages",
                "org.elasticsearch:elasticsearch-spark-30_2.12:8.12.2"
            )
            .config("spark.es.nodes",          "localhost")
            .config("spark.es.port",           "9200")
            .config("spark.es.nodes.wan.only", "true")
            .getOrCreate()
    )


def main():
    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    # Lecture de l'index ES
    df = spark.read.format("org.elasticsearch.spark.sql").load(ES_INDEX)
    print(f"Documents lus : {df.count()}")
    df.printSchema()

    # Matchs terminés uniquement
    df_ft = df.filter(F.col("match_status") == "FT")

    # Matchs par journée
    print("Matchs par journee :")
    df_ft.groupBy("league_round") \
         .agg(F.count("*").alias("nb_matchs")) \
         .orderBy("league_round") \
         .show(40)

    # Statistiques de buts par ligue
    print("Statistiques de buts par ligue :")
    df_ft.groupBy("league_name") \
         .agg(
             F.count("*").alias("nb_matchs"),
             F.round(F.avg("home_goals"), 2).alias("moy_buts_domicile"),
             F.round(F.avg("away_goals"), 2).alias("moy_buts_exterieur"),
             F.sum("home_goals").alias("total_buts_domicile"),
             F.sum("away_goals").alias("total_buts_exterieur"),
         ) \
         .show()

    # Top 10 équipes par buts marqués à domicile
    print("Top 10 equipes (buts domicile) :")
    df_ft.groupBy("home_team") \
         .agg(
             F.count("*").alias("matchs_domicile"),
             F.sum("home_goals").alias("buts_domicile"),
         ) \
         .orderBy(F.desc("buts_domicile")) \
         .show(10)

    # Matchs par stade
    print("Matchs par stade :")
    df.groupBy("venue_name", "venue_city") \
      .agg(F.count("*").alias("nb_matchs")) \
      .orderBy(F.desc("nb_matchs")) \
      .show(20)

    spark.stop()
    print("Job termine.")


if __name__ == "__main__":
    main()
