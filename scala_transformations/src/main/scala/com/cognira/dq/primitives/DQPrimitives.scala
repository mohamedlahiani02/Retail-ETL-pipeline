package com.cognira.dq.primitives

import org.apache.spark.sql.{DataFrame, functions => F}

trait DQPrimitives {

  def nullCheck(df: DataFrame, cols: Seq[String]): DataFrame =
    df.na.drop("any", cols)

  // dropDuplicates is hash-based — far more memory efficient than Window+row_number on large tables
  def duplicateCheck(df: DataFrame, pkCols: Seq[String]): DataFrame =
    df.dropDuplicates(pkCols)

  def fkCheck(
      df: DataFrame,
      fkCol: String,
      refDf: DataFrame,
      refCol: String,
      broadcastRef: Boolean = false
  ): DataFrame = {
    val ref = if (broadcastRef) F.broadcast(refDf.select(refCol).distinct()) else refDf.select(refCol).distinct()
    df.join(ref, df(fkCol) === ref(refCol), "left_semi")
  }

  def valueSetCheck(df: DataFrame, checkCol: String, validValues: Set[String]): DataFrame =
    df.filter(F.col(checkCol).isin(validValues.toSeq: _*))

  def dateOrderCheck(df: DataFrame, startCol: String, endCol: String): DataFrame =
    df.filter(F.col(startCol) <= F.col(endCol))

  def logNullStats(df: DataFrame, cols: Seq[String], tableLabel: String): Unit = {
    val total = df.count()
    cols.foreach { c =>
      val nullCount = df.filter(F.col(c).isNull).count()
      println(
        s"[$tableLabel] Column '$c': $nullCount nulls out of $total rows (${if (total > 0) f"${nullCount * 100.0 / total}%.2f"
          else "0.00"}%)"
      )
    }
  }
}
