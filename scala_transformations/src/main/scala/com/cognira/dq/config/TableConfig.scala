package com.cognira.dq.config

object TableConfig {

  val catalog = "de_internship_data_source"
  var bronzeSchema = "bronze"
  var silverSchema = "silver"

  def init(spark: org.apache.spark.sql.SparkSession): Unit = {
    bronzeSchema = spark.conf.get("spark.cognira.bronzeSchema", "bronze")
    silverSchema = spark.conf.get("spark.cognira.silverSchema", "silver")
  }

  def bronzeTable(name: String): String = s"$catalog.$bronzeSchema.$name"
  def silverTable(name: String): String = s"$catalog.$silverSchema.$name"

  // Bronze table names
  val BRONZE_CALENDAR_HIERARCHY = "cdf_inbound_calendar_hierarchy"
  val BRONZE_VENDOR = "cdf_inbound_vendor"
  val BRONZE_PRODUCT_HIERARCHY = "cdf_inbound_product_hierarchy"
  val BRONZE_PRODUCT_ATTRIBUTES = "cdf_inbound_product_attributes"
  val BRONZE_LOCATION_HIERARCHY = "cdf_inbound_location_hierarchy"
  val BRONZE_LOCATION_ATTRIBUTES = "cdf_inbound_location_attributes"
  val BRONZE_PROMOTION = "cdf_inbound_promotion"
  val BRONZE_OFFER = "cdf_inbound_offer"
  val BRONZE_PRICE = "cdf_inbound_price"
  val BRONZE_COST = "cdf_inbound_cost"
  val BRONZE_TRANSACTION_HEADER = "cdf_inbound_sales_transaction"
  val BRONZE_TRANSACTION_LINE = "cdf_inbound_sales_transaction_line"

  // Silver table names
  val SILVER_CALENDAR_HIERARCHY = "calendar_hierarchy"
  val SILVER_VENDOR = "vendor"
  val SILVER_PRODUCT_HIERARCHY = "product_hierarchy"
  val SILVER_PRODUCT_ATTRIBUTES = "product_attributes"
  val SILVER_LOCATION_HIERARCHY = "location_hierarchy"
  val SILVER_LOCATION_ATTRIBUTES = "location_attributes"
  val SILVER_PROMOTION = "promo"
  val SILVER_OFFER = "offer"
  val SILVER_PRICE = "price"
  val SILVER_COST = "cost"
  val SILVER_TRANSACTION_HEADER = "sales_transaction"
  val SILVER_TRANSACTION_LINE = "sales_transaction_line"
}
