package com.cognira.dq.checks

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.DataFrame

object LocationChecks extends DQPrimitives {

  def cleanHierarchy(df: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("location_id"))
    duplicateCheck(noNulls, Seq("location_id"))
  }

  def cleanAttributes(df: DataFrame, cleanHierDf: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("location_id"))
    val deduped = duplicateCheck(noNulls, Seq("location_id"))
    fkCheck(deduped, "location_id", cleanHierDf, "location_id", broadcastRef = true)
  }
}
