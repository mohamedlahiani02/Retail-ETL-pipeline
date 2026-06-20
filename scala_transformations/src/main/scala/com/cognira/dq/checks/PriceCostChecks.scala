package com.cognira.dq.checks

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.DataFrame

object PriceCostChecks extends DQPrimitives {

  private val validPriceTypes = Set("Regular", "Clearance")

  def cleanPrice(df: DataFrame, cleanProductAttrDf: DataFrame, cleanLocationHierDf: DataFrame): DataFrame = {
    val pkCols = Seq("product_id", "location_id", "effective_date", "price_type")
    val noNulls = nullCheck(df, pkCols)
    val deduped = duplicateCheck(noNulls, pkCols)
    val fkProd = fkCheck(deduped, "product_id", cleanProductAttrDf, "product_id", broadcastRef = true)
    val fkLoc = fkCheck(fkProd, "location_id", cleanLocationHierDf, "location_id", broadcastRef = true)
    valueSetCheck(fkLoc, "price_type", validPriceTypes)
  }

  def cleanCost(df: DataFrame, cleanProductAttrDf: DataFrame, cleanLocationHierDf: DataFrame): DataFrame = {
    val pkCols = Seq("product_id", "location_id", "effective_date")
    val noNulls = nullCheck(df, pkCols)
    val deduped = duplicateCheck(noNulls, pkCols)
    val fkProd = fkCheck(deduped, "product_id", cleanProductAttrDf, "product_id", broadcastRef = true)
    fkCheck(fkProd, "location_id", cleanLocationHierDf, "location_id", broadcastRef = true)
  }
}
