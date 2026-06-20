package com.cognira.dq.checks

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.{DataFrame, functions => F}

object TransactionChecks extends DQPrimitives {

  private val validTenderTypes = Set("Cash", "Check", "Credit", "Split")
  private val validSaleTypes = Set("Regular", "Promotion", "Clearance", "Return")

  def cleanHeader(df: DataFrame, cleanLocationDf: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("transaction_id"))
    val deduped = duplicateCheck(noNulls, Seq("transaction_id"))
    val fkLoc = fkCheck(deduped, "location_id", cleanLocationDf, "location_id", broadcastRef = true)
    valueSetCheck(fkLoc, "tender_type", validTenderTypes)
  }

  def cleanLine(df: DataFrame, cleanHeaderDf: DataFrame, cleanProductHierDf: DataFrame): DataFrame = {
    val pkCols = Seq("transaction_id", "transaction_line_id")
    val noNulls = nullCheck(df, pkCols)
    val deduped = duplicateCheck(noNulls, pkCols)
    val fkTxn = fkCheck(deduped, "transaction_id", cleanHeaderDf, "transaction_id", broadcastRef = false)
    val fkProd = fkCheck(fkTxn, "scan_code_id", cleanProductHierDf, "scan_code_id", broadcastRef = true)
    val typeOk = valueSetCheck(fkProd, "sale_type", validSaleTypes)
    typeOk.filter(
      (F.col("sale_quantity") > 0 && F.col("sales_dollars") >= 0) || F.col("sale_type") === "Return"
    )
  }
}
