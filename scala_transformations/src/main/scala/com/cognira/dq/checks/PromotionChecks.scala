package com.cognira.dq.checks

import com.cognira.dq.primitives.DQPrimitives
import org.apache.spark.sql.{DataFrame, functions => F}

object PromotionChecks extends DQPrimitives {

  private val validPromotionTypes = Set("Discount", "BOGO", "Clearance")
  private val validPromotionObjectives = Set("Volume", "Traffic", "Margin")

  def cleanPromo(df: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("external_promotion_id"))
    val deduped = duplicateCheck(noNulls, Seq("external_promotion_id"))
    val typeOk = valueSetCheck(deduped, "promotion_type", validPromotionTypes)
    valueSetCheck(typeOk, "promotion_objective", validPromotionObjectives)
  }

  def cleanOffer(df: DataFrame, cleanPromoDf: DataFrame): DataFrame = {
    val noNulls = nullCheck(df, Seq("external_offer_id"))
    val deduped = duplicateCheck(noNulls, Seq("external_offer_id"))

    val nullPromo = deduped.filter(F.col("external_promotion_id").isNull)
    val hasPromo = deduped.filter(F.col("external_promotion_id").isNotNull)

    val checkedPromo = fkCheck(hasPromo, "external_promotion_id", cleanPromoDf, "external_promotion_id")

    nullPromo.unionByName(checkedPromo)
  }
}
