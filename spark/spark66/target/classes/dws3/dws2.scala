package dws3

import mysql.mmm
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window

object dws2 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df = spark.table("dws_ds_hudi.province_consumption_day_aggr")

    val dfv = df
      .where($"year" === lit(2020))
      .where($"month" === lit(4))
      .withColumn("pr", $"total_amount" / $"total_count")
      .withColumn("mon", sum($"total_amount").over(Window.partitionBy($"region_id")))
      .withColumn("cnt", sum($"total_count").over(Window.partitionBy($"region_id")))
      .withColumn("re", $"mon" / $"cnt")
      .select(
        $"region_id".alias("regionid")
        , $"region_name".alias("regionname")
        , $"pr".alias("provinceavgconsumption")
        , $"province_id".alias("provinceid")
        , $"province_name".alias("provincename")
        , $"re".alias("regionavgconsumption")
        , when($"pr" > $"re", "高")
          .when($"pr" < $"re", "低")
          .otherwise("相同").alias("comparison")
      )
      .distinct()

    mmm.writemysql(dfv,"shtd_result.provinceavgcmpregion")


    spark.close()
  }

}
