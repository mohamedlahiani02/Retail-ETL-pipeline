package com.cognira.dq

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.BeforeAndAfterAll

class DQPrimitivesSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with DQPrimitives {

  @transient var spark: SparkSession = _

  override def beforeAll(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[*]")
      .appName("DQPrimitivesSpec")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .getOrCreate()
  }

  override def afterAll(): Unit = {
    if (spark != null) spark.stop()
  }

  private def mkDf(rows: Seq[Row], schema: StructType): DataFrame =
    spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)

  // ── nullCheck ──────────────────────────────────────────────────

  "nullCheck" should "drop rows with null values in specified columns" in {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType),
        StructField("name", StringType),
        StructField("value", IntegerType)
      )
    )
    val data = Seq(
      Row(1, "a", 10),
      Row(2, null, 20),
      Row(3, "c", null),
      Row(4, "d", 40)
    )
    val result = nullCheck(mkDf(data, schema), Seq("name", "value"))
    result.count() shouldBe 2
    result.collect().map(_.getInt(0)).sorted shouldBe Array(1, 4)
  }

  it should "return all rows when no nulls exist" in {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType),
        StructField("name", StringType)
      )
    )
    val data = Seq(Row(1, "a"), Row(2, "b"))
    nullCheck(mkDf(data, schema), Seq("name")).count() shouldBe 2
  }

  // ── duplicateCheck ─────────────────────────────────────────────

  "duplicateCheck" should "remove duplicate rows by primary key columns" in {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType),
        StructField("name", StringType)
      )
    )
    val data = Seq(
      Row(1, "a"),
      Row(1, "b"),
      Row(2, "c")
    )
    val result = duplicateCheck(mkDf(data, schema), Seq("id"))
    result.count() shouldBe 2
    result.select("id").distinct().count() shouldBe 2
  }

  it should "return all rows when no duplicates exist" in {
    val schema = StructType(Seq(StructField("id", IntegerType)))
    val data = Seq(Row(1), Row(2), Row(3))
    duplicateCheck(mkDf(data, schema), Seq("id")).count() shouldBe 3
  }

  // ── fkCheck ────────────────────────────────────────────────────

  "fkCheck" should "keep only rows whose foreign key exists in the reference table" in {
    val factSchema = StructType(
      Seq(
        StructField("order_id", IntegerType),
        StructField("product_id", IntegerType)
      )
    )
    val refSchema = StructType(
      Seq(
        StructField("product_id", IntegerType),
        StructField("product_name", StringType)
      )
    )
    val facts = Seq(Row(1, 100), Row(2, 200), Row(3, 999))
    val refs = Seq(Row(100, "Widget"), Row(200, "Gadget"))

    val result = fkCheck(mkDf(facts, factSchema), "product_id", mkDf(refs, refSchema), "product_id")
    result.count() shouldBe 2
    result.collect().map(_.getInt(0)).sorted shouldBe Array(1, 2)
  }

  it should "return empty DataFrame when no foreign keys match" in {
    val factSchema = StructType(Seq(StructField("fk", IntegerType)))
    val refSchema = StructType(Seq(StructField("pk", IntegerType)))
    val result = fkCheck(mkDf(Seq(Row(1)), factSchema), "fk", mkDf(Seq(Row(99)), refSchema), "pk")
    result.count() shouldBe 0
  }

  // ── valueSetCheck ──────────────────────────────────────────────

  "valueSetCheck" should "keep only rows whose column value is in the allowed set" in {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType),
        StructField("status", StringType)
      )
    )
    val data = Seq(Row(1, "active"), Row(2, "deleted"), Row(3, "active"), Row(4, "unknown"))
    val result = valueSetCheck(mkDf(data, schema), "status", Set("active", "deleted"))
    result.count() shouldBe 3
  }

  it should "return empty DataFrame when no values match" in {
    val schema = StructType(Seq(StructField("status", StringType)))
    val result = valueSetCheck(mkDf(Seq(Row("x")), schema), "status", Set("a", "b"))
    result.count() shouldBe 0
  }

  // ── dateOrderCheck ─────────────────────────────────────────────

  "dateOrderCheck" should "keep only rows where start date is before or equal to end date" in {
    val schema = StructType(
      Seq(
        StructField("id", IntegerType),
        StructField("start_date", StringType),
        StructField("end_date", StringType)
      )
    )
    val data = Seq(
      Row(1, "2025-01-01", "2025-12-31"),
      Row(2, "2025-06-01", "2025-01-01"),
      Row(3, "2025-03-15", "2025-03-15")
    )
    val result = dateOrderCheck(mkDf(data, schema), "start_date", "end_date")
    result.count() shouldBe 2
    result.collect().map(_.getInt(0)).sorted shouldBe Array(1, 3)
  }
}
