"""
Test rapide de connexion PySpark → Elasticsearch.
Exécuter pour vérifier que Spark peut lire l'index.

Usage :  python pyspark_es_config.py
"""

from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
            .appName("ES-Connection-Test")
            .master("local[*]")
            .config("spark.jars.packages",
                    "org.elasticsearch:elasticsearch-spark-30_2.12:8.12.2")
            .config("spark.es.nodes", "localhost")
            .config("spark.es.port", "9200")
            .config("spark.es.nodes.wan.only", "true")
            .getOrCreate()
    )

    df = spark.read.format("org.elasticsearch.spark.sql").load("football-matches-*")

    print(f"Connexion OK – {df.count()} documents trouvés.")
    df.show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
