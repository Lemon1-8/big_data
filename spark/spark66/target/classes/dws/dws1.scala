package dws

import hudi.hhh
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window

object dws1 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_in = spark.table("dwd_ds_hudi.fact_order_info")
    val df_re = spark.table("dwd_ds_hudi.dim_region")
    val df_pr = spark.table("dwd_ds_hudi.dim_province")

    val dfv = df_re
      .join(df_pr, df_pr("region_id") === df_re("id"))
      .join(df_in, df_in("province_id") === df_pr("id"))
      .withColumn("year", year(df_in("create_time")))
      .withColumn("month", month(df_in("create_time")))
      .groupBy($"year", $"month", $"region_id", $"region_name", $"province_id", $"name")
      .agg(
        sum($"final_total_amount").alias("sum_mon")
        , count(df_in("id")).alias("sum_cnt")
      )
      .withColumn("sequence", dense_rank().over(Window.partitionBy($"year", $"month", $"region_id").orderBy($"sum_mon".desc)))
      .withColumn("uuid", concat(lit("uuid"), $"province_id"))
      .select(
        $"uuid"
        , $"province_id"
        , $"name".alias("province_name")
        , $"region_id".cast("int")
        , $"region_name"
        , $"sum_mon".alias("total_amount")
        , $"sum_cnt".alias("total_count")
        , $"sequence"
        , $"year"
        , $"month"
      )

    hhh.writehudi(dfv, "uuid", "total_count", "year,month", "province_consumption_day_aggr", "dws_ds_hudi", "/user/hive/warehouse/dws_ds_hudi.db/province_consumption_day_aggr")

    spark.sql("select count(uuid) from dws_ds_hudi.province_consumption_day_aggr").show()
    spark.sql("select cast(total_amount as bigint)as total_amount from dws_ds_hudi.province_consumption_day_aggr").show()

    spark.close()
  }

}
