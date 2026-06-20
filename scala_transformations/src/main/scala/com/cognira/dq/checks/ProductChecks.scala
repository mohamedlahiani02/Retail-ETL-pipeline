package com.cognira.dq.checks

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.DataFrame

object ProductChecks extends DQPrimitives {

  def cleanHierarchy(df: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("scan_code_id"))
    duplicateCheck(noNulls, Seq("scan_code_id"))
  }

  def cleanAttributes(df: DataFrame, cleanHierDf: DataFrame, cleanVendorDf: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("product_id"))
    val deduped = duplicateCheck(noNulls, Seq("product_id"))
    val fkProd = fkCheck(deduped, "product_id", cleanHierDf, "product_id", broadcastRef = true)
    fkCheck(fkProd, "primary_vendor_id", cleanVendorDf, "vendor_id", broadcastRef = true)
  }
}
