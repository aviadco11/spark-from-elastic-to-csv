"""Read data from Elasticsearch using PySpark and write to partitioned CSV files."""

import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, StructType

ROWS_PER_PARTITION = 100_000

def flatten_for_csv(dataframe):
    """Cast nested columns (struct/array/map) to JSON strings for CSV compatibility."""
    flat_cols = []
    for field in dataframe.schema.fields:
        if isinstance(field.dataType, (StructType, ArrayType, MapType)):
            flat_cols.append(F.to_json(F.col(field.name)).alias(field.name))
        else:
            flat_cols.append(F.col(field.name))
    return dataframe.select(flat_cols)

def main():
    endpoint = os.environ["ELASTIC_ENDPOINT"]
    index = os.environ["ELASTIC_INDEX"]
    user = os.environ["ELASTIC_USER"]
    password = os.environ["ELASTIC_PASSWORD"]
    spark_master = os.environ.get("SPARK_MASTER", "local[*]")
    output_dir = os.environ.get(
        "OUTPUT_PATH", os.path.join(os.path.dirname(__file__), "output")
    )

    nodes = endpoint.replace("https://", "").replace("http://", "")

    spark = (
        SparkSession.builder.appName("ElasticToCSV")
        .master(spark_master)
        .config(
            "spark.jars.packages",
            "org.elasticsearch:elasticsearch-spark-30_2.12:8.13.4",
        )
        .getOrCreate()
    )

    df = (
        spark.read.format("org.elasticsearch.spark.sql")
        .option("es.nodes", nodes)
        .option("es.port", "443")
        .option("es.net.ssl", "true")
        .option("es.net.http.auth.user", user)
        .option("es.net.http.auth.pass", password)
        .option("es.nodes.wan.only", "true")
        .option("es.resource", index)
        .option("es.scroll.size", "1000")
        .option("es.http.timeout", "60s")
        .option("es.http.retries", "3")
        .option("es.scroll.keepalive", "10m")
        .load()
    )

    df.printSchema()

    df_flat = flatten_for_csv(df)

    # Repartition so each output file holds ~ROWS_PER_PARTITION rows.
    # With 14.6M docs this produces ~147 part files, written fully in parallel.
    num_partitions = max(1, 14_671_720 // ROWS_PER_PARTITION)
    csv_out = os.path.join(output_dir, "output_csv")

    (
        df_flat.repartition(num_partitions)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(csv_out)
    )

    print(f"Done. CSV written to: {csv_out} ({num_partitions} part files)")
    spark.stop()

if __name__ == "__main__":
    main()


