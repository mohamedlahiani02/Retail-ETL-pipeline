package com.cognira.dq.checks

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.DataFrame

object VendorChecks extends DQPrimitives {

  def cleanVendor(df: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("vendor_id"))
    duplicateCheck(noNulls, Seq("vendor_id"))
  }
}
