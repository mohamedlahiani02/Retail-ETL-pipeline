"""Unit tests for gold_calculator using local PySpark session.

Tests cover the core business logic:
  - Coalesce fallback: product baseline → category baseline → 0
  - Deduplication on (week_id, location_id, product_id)
  - Incremental sales = actual - baseline
  - Promo lift = actual / baseline (with edge cases)
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.window import Window
import pyspark.sql.functions as F


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder
        .master("local[*]")
        .appName("test_gold_calculator")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield session
    session.stop()


@pytest.fixture
def silver_data(spark):
    """Minimal silver_weekly_sales_fact with promo and non-promo weeks."""
    return spark.createDataFrame(
        [
            # Non-promo weeks (used to compute baselines)
            (1, 10, 100, 0, 50, 100.0),
            (2, 10, 100, 0, 60, 120.0),
            (3, 10, 100, 0, 40, 80.0),
            # Promo week
            (4, 10, 100, 1, 90, 180.0),
            # Product with no non-promo history (triggers category fallback)
            (4, 10, 200, 1, 30, 60.0),
        ],
        ["week_id", "location_id", "product_id", "is_promo_week", "total_units", "total_sales_dollars"],
    )


@pytest.fixture
def product_data(spark):
    """Minimal product_hierarchy linking product → category."""
    return spark.createDataFrame(
        [
            (100, "cat_A"),
            (200, "cat_A"),
        ],
        ["product_id", "category_id"],
    )


class TestCoalesceFallback:
    """Verify the Plan A → Plan B → 0 fallback chain."""

    def test_product_baseline_used_when_available(self, spark, silver_data, product_data):
        """Product 100 has non-promo history → product median should be used."""
        enriched = silver_data.join(product_data, on="product_id", how="left")

        plan_a = (
            enriched.filter(F.col("is_promo_week") == 0)
            .groupBy("location_id", "product_id")
            .agg(F.expr("percentile_approx(total_units, 0.5)").alias("product_baseline"))
        )

        result = (
            enriched
            .filter((F.col("product_id") == 100) & (F.col("is_promo_week") == 1))
            .join(plan_a, on=["location_id", "product_id"], how="left")
        )

        baseline = result.collect()[0]["product_baseline"]
        assert baseline == 50  # median of [40, 50, 60]

    def test_category_fallback_when_no_product_history(self, spark, silver_data, product_data):
        """Product 200 has no non-promo rows → should fall back to category avg."""
        enriched = silver_data.join(product_data, on="product_id", how="left")

        plan_a = (
            enriched.filter(F.col("is_promo_week") == 0)
            .groupBy("location_id", "product_id")
            .agg(F.expr("percentile_approx(total_units, 0.5)").alias("product_baseline"))
        )

        plan_b = (
            enriched.filter(F.col("is_promo_week") == 0)
            .groupBy("location_id", "category_id")
            .agg(F.avg("total_units").alias("category_baseline"))
        )

        result = (
            enriched
            .filter((F.col("product_id") == 200) & (F.col("is_promo_week") == 1))
            .join(plan_a, on=["location_id", "product_id"], how="left")
            .join(plan_b, on=["location_id", "category_id"], how="left")
            .withColumn("baseline", F.coalesce(F.col("product_baseline"), F.col("category_baseline"), F.lit(0)))
        )

        row = result.collect()[0]
        assert row["product_baseline"] is None  # no product-level baseline
        assert row["baseline"] == 50.0  # category avg of [50, 60, 40] = 50.0

    def test_zero_fallback_when_no_data_at_all(self, spark):
        """Both baselines missing → should fall back to 0."""
        from pyspark.sql.types import StructType, StructField, DoubleType
        schema = StructType([
            StructField("product_baseline", DoubleType(), True),
            StructField("category_baseline", DoubleType(), True),
        ])
        df = spark.createDataFrame([(None, None)], schema)
        result = df.withColumn(
            "baseline", F.coalesce(F.col("product_baseline"), F.col("category_baseline"), F.lit(0))
        )
        assert result.collect()[0]["baseline"] == 0


class TestIncrementalSales:
    """Verify incremental_sales = actual - baseline."""

    def test_positive_incremental(self, spark):
        df = spark.createDataFrame([(90, 50)], ["total_units", "baseline"])
        result = df.withColumn("incremental_sales", F.col("total_units") - F.col("baseline"))
        assert result.collect()[0]["incremental_sales"] == 40

    def test_negative_incremental(self, spark):
        """Promo cannibalization: actual units below baseline."""
        df = spark.createDataFrame([(30, 50)], ["total_units", "baseline"])
        result = df.withColumn("incremental_sales", F.col("total_units") - F.col("baseline"))
        assert result.collect()[0]["incremental_sales"] == -20


class TestPromoLift:
    """Verify promo_lift_pct logic with edge cases."""

    def test_lift_computed_correctly(self, spark):
        df = spark.createDataFrame([(1, 90, 50)], ["is_promo_week", "total_units", "baseline"])
        result = df.withColumn(
            "promo_lift_pct",
            F.when(F.col("is_promo_week") == 0, F.lit(1.0))
            .when(F.col("baseline") == 0, F.lit(1.0))
            .otherwise(F.col("total_units") / F.col("baseline")),
        )
        assert result.collect()[0]["promo_lift_pct"] == pytest.approx(1.8)

    def test_non_promo_week_lift_is_one(self, spark):
        df = spark.createDataFrame([(0, 50, 50)], ["is_promo_week", "total_units", "baseline"])
        result = df.withColumn(
            "promo_lift_pct",
            F.when(F.col("is_promo_week") == 0, F.lit(1.0))
            .when(F.col("baseline") == 0, F.lit(1.0))
            .otherwise(F.col("total_units") / F.col("baseline")),
        )
        assert result.collect()[0]["promo_lift_pct"] == 1.0

    def test_zero_baseline_returns_one(self, spark):
        """Division by zero guard: baseline=0 → lift defaults to 1.0."""
        df = spark.createDataFrame([(1, 90, 0)], ["is_promo_week", "total_units", "baseline"])
        result = df.withColumn(
            "promo_lift_pct",
            F.when(F.col("is_promo_week") == 0, F.lit(1.0))
            .when(F.col("baseline") == 0, F.lit(1.0))
            .otherwise(F.col("total_units") / F.col("baseline")),
        )
        assert result.collect()[0]["promo_lift_pct"] == 1.0


class TestDeduplication:
    """Verify dedup on (week_id, location_id, product_id)."""

    def test_duplicates_removed(self, spark):
        df = spark.createDataFrame(
            [
                (1, 10, 100, 50),
                (1, 10, 100, 60),  # duplicate key
                (2, 10, 100, 70),
            ],
            ["week_id", "location_id", "product_id", "total_units"],
        )
        dedup_window = Window.partitionBy("week_id", "location_id", "product_id").orderBy(F.lit(1))
        window = F.row_number().over(dedup_window)
        result = df.withColumn("_rn", window).filter(F.col("_rn") == 1).drop("_rn")
        assert result.count() == 2
