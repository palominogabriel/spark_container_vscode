from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_spark_session():
    """
    Creates a Spark session.
    Delta support is pre-configured via Docker Env Vars.
    """
    return (
        SparkSession.builder.master("local[2]")  # type: ignore
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.ui.enabled", "false")
        .appName("DevContainerDemo")
        .getOrCreate()
    )


def process_revenue(df):
    """
    Standardizes revenue data:
    1. Filters non-active accounts.
    2. Calculates tax.
    """
    return df.filter(F.col("status") == "active").withColumn(
        "total_revenue", F.col("amount") * 1.2
    )


if __name__ == "__main__":
    spark = get_spark_session()

    # Mock Data Creation
    data = [("Client_A", "active", 1000.0), ("Client_B", "inactive", 500.0)]
    df = spark.createDataFrame(data, ["client", "status", "amount"])

    # Transformation
    result = process_revenue(df)

    # Write to Delta Lake
    result.write.format("delta").mode("overwrite").save("./revenue_data")
    result.show()
