package com.cognira.dq.checks

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.DataFrame

object CalendarChecks extends DQPrimitives {

  def cleanHierarchy(df: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("day_id"))
    duplicateCheck(noNulls, Seq("day_id"))
  }
}
