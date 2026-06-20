"""Gold-layer promotion-effectiveness metrics computation."""

# Demo change (take 2): triggers a fresh build of the Gold wheel for the end-to-end pipeline demo.

import argparse
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F

def calculate_and_save_gold_metrics(spark: SparkSession, silver_db: str, gold_db: str):

    df_silver = spark.table(f"{silver_db}.silver_weekly_sales_fact")
    df_product = spark.table(f"{silver_db}.product_hierarchy")
    # 2. Enrich Silver Data with Category
    df_enriched = df_silver.join(df_product, on="product_id", how="left")

    # STEP 1: Plan A (The Standard Product-Level Baseline)
    df_plan_a = (
        df_enriched.filter(F.col("is_promo_week") == 0)
        .groupBy("location_id", "product_id")
        .agg(F.expr("percentile_approx(total_units, 0.5)").alias("product_baseline"))
    )
    # STEP 2: Plan B (The Category Proxy)
    df_plan_b = (
        df_enriched.filter(F.col("is_promo_week") == 0)
        .groupBy("location_id", "category_id")
        .agg(F.avg("total_units").alias("category_baseline"))
    )
    # STEP 3 & 4: The Join and Final Metrics
    df_gold_metrics = (
        df_enriched
        .join(df_plan_a, on=["location_id", "product_id"], how="left")
        .join(df_plan_b, on=["location_id", "category_id"], how="left")

        # Apply the Fallback Magic
        .withColumn("baseline", F.coalesce(F.col("product_baseline"), F.col("category_baseline"), F.lit(0)))

        # Calculate Incremental Sales
        .withColumn("incremental_sales", F.col("total_units") - F.col("baseline"))

        # Calculate Promo Lift %
        .withColumn("promo_lift_pct",
                    F.when(F.col("is_promo_week") == 0, F.lit(1.0))
                    .when(F.col("baseline") == 0, F.lit(1.0))
                    .otherwise(F.col("total_units") / F.col("baseline"))
                    )

        # Select final columns
        .select(
            "week_id", "location_id", "product_id", "category_id", "is_promo_week",
            F.col("total_units").alias("actual_units"), "total_sales_dollars",
            "baseline", "incremental_sales", "promo_lift_pct"
        )
    )
    # STEP 5: Dedup on (week_id, location_id, product_id)
    dedup_window = Window.partitionBy("week_id", "location_id", "product_id").orderBy(F.lit(1))
    df_gold_metrics = (
        df_gold_metrics
        .withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )
    # STEP 6: Save to the Gold Layer
    target_table = f"{gold_db}.gold_promo_effectiveness"
    print(f"Writing final metrics to {target_table}...")

    (
        df_gold_metrics.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(target_table)
    )

    print("Gold layer computation complete!")


# THE ENTRY POINT FOR DATABRICKS WHEEL TASK
def main():
    # Parse the parameters passed by the Databricks UI
    parser = argparse.ArgumentParser(description="Run Gold Metrics")
    parser.add_argument("--silver_db", type=str, required=True, help="Silver database name")
    parser.add_argument("--gold_db", type=str, required=True, help="Gold database name")
    args = parser.parse_args()

    # Get the active Databricks Spark Session
    spark = SparkSession.builder.getOrCreate()

    # Execute the logic
    calculate_and_save_gold_metrics(spark, args.silver_db, args.gold_db)

if __name__ == "__main__":
    main()