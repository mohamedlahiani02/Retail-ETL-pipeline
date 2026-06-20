package com.cognira.dq

import com.cognira.dq.checks._
import com.cognira.dq.config.TableConfig
import com.cognira.dq.config.TableConfig.{bronzeTable, silverTable}
import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.storage.StorageLevel

object SilverPipelineJob extends DQPrimitives {

  def main(args: Array[String]): Unit = {
    val spark = SparkSession
      .builder()
      .appName("SilverPipelineJob")
      .getOrCreate()

    // Adaptive Query Execution — optimizes shuffle partitions at runtime
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

    // Read schema overrides from Spark conf (e.g. bronze_test, silver_test)
    TableConfig.init(spark)

    // --- Read Bronze tables ---
    val bronzeCalendar = spark.table(bronzeTable(TableConfig.BRONZE_CALENDAR_HIERARCHY))
    val bronzeVendor = spark.table(bronzeTable(TableConfig.BRONZE_VENDOR))
    val bronzeProductHier = spark.table(bronzeTable(TableConfig.BRONZE_PRODUCT_HIERARCHY))
    val bronzeProductAttr = spark.table(bronzeTable(TableConfig.BRONZE_PRODUCT_ATTRIBUTES))
    val bronzeLocationHier = spark.table(bronzeTable(TableConfig.BRONZE_LOCATION_HIERARCHY))
    val bronzeLocationAttr = spark.table(bronzeTable(TableConfig.BRONZE_LOCATION_ATTRIBUTES))
    val bronzePromotion = spark.table(bronzeTable(TableConfig.BRONZE_PROMOTION))
    val bronzeOffer = spark.table(bronzeTable(TableConfig.BRONZE_OFFER))
    val bronzePrice = spark.table(bronzeTable(TableConfig.BRONZE_PRICE))
    val bronzeCost = spark.table(bronzeTable(TableConfig.BRONZE_COST))
    val bronzeTxnHeader = spark.table(bronzeTable(TableConfig.BRONZE_TRANSACTION_HEADER))

    // -----------------------------------------------------------------------
    // CACHE POLICY:
    //   Only persist DFs used as FK references more than once.
    //   Use MEMORY_AND_DISK so Spark spills to disk instead of crashing.
    //   No .count() calls — cache materializes automatically on first write.
    // -----------------------------------------------------------------------

    // a. Calendar — write only, no cache needed
    val cleanCalendar = CalendarChecks.cleanHierarchy(bronzeCalendar)
    logNullStats(
      cleanCalendar,
      Seq(
        "week_id",
        "week_label",
        "period_id",
        "period_label",
        "quarter_id",
        "quarter_label",
        "year_id",
        "year_label"
      ),
      "CalendarHierarchy"
    )
    writeSilver(cleanCalendar, TableConfig.SILVER_CALENDAR_HIERARCHY)

    // b. Vendor — used once as FK ref for productAttr, no cache needed
    val cleanVendor = VendorChecks.cleanVendor(bronzeVendor)
    writeSilver(cleanVendor, TableConfig.SILVER_VENDOR)

    // c. Location Hierarchy — FK ref for: locationAttr, price, cost, txnHeader (4 uses) → CACHE
    val cleanLocationHier = LocationChecks
      .cleanHierarchy(bronzeLocationHier)
      .persist(StorageLevel.MEMORY_AND_DISK)
    logNullStats(
      cleanLocationHier,
      Seq(
        "district_id",
        "district_label",
        "region_id",
        "region_label"
      ),
      "LocationHierarchy"
    )
    writeSilver(cleanLocationHier, TableConfig.SILVER_LOCATION_HIERARCHY)

    // d. Location Attributes — write only, no cache needed
    val cleanLocationAttr = LocationChecks.cleanAttributes(bronzeLocationAttr, cleanLocationHier)
    writeSilver(cleanLocationAttr, TableConfig.SILVER_LOCATION_ATTRIBUTES)

    // e. Product Hierarchy — used once as FK ref for productAttr, no cache needed
    val cleanProductHier = ProductChecks.cleanHierarchy(bronzeProductHier)
    logNullStats(
      cleanProductHier,
      Seq(
        "category_id",
        "category_label",
        "department_id",
        "department_label"
      ),
      "ProductHierarchy"
    )
    writeSilver(cleanProductHier, TableConfig.SILVER_PRODUCT_HIERARCHY)

    // f. Product Attributes — FK ref for: price, cost (2 uses) → CACHE
    val cleanProductAttr = ProductChecks
      .cleanAttributes(bronzeProductAttr, cleanProductHier, cleanVendor)
      .persist(StorageLevel.MEMORY_AND_DISK)
    writeSilver(cleanProductAttr, TableConfig.SILVER_PRODUCT_ATTRIBUTES)

    // g. Promotion — used once as FK ref for offer, no cache needed
    val cleanPromo = PromotionChecks.cleanPromo(bronzePromotion)
    writeSilver(cleanPromo, TableConfig.SILVER_PROMOTION)

    // h. Offer — write only, no cache needed
    val cleanOffer = PromotionChecks.cleanOffer(bronzeOffer, cleanPromo)
    writeSilver(cleanOffer, TableConfig.SILVER_OFFER)

    // i. Price — write only, no cache needed
    val cleanPrice = PriceCostChecks.cleanPrice(bronzePrice, cleanProductAttr, cleanLocationHier)
    writeSilver(cleanPrice, TableConfig.SILVER_PRICE)

    // j. Cost — write only, no cache needed
    val cleanCost = PriceCostChecks.cleanCost(bronzeCost, cleanProductAttr, cleanLocationHier)
    writeSilver(cleanCost, TableConfig.SILVER_COST)

    // Price + Cost done — release product attr cache
    cleanProductAttr.unpersist()

    // k. Transaction Header — write only (txn line handled in notebook), no cache needed
    val cleanTxnHeader = TransactionChecks.cleanHeader(bronzeTxnHeader, cleanLocationHier)
    writeSilver(cleanTxnHeader, TableConfig.SILVER_TRANSACTION_HEADER)

    // All done — release location hierarchy cache
    cleanLocationHier.unpersist()

    println("Silver pipeline completed successfully.")
  }

  private def writeSilver(df: DataFrame, tableName: String): Unit = {
    df.write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable(silverTable(tableName))
    println(s"Written ${silverTable(tableName)}")
  }
}
