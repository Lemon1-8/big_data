package dws3

import mysql.mmm
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window

object dws3 {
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
      .groupBy($"region_id",$"region_name",$"province_id",$"province_name")
      .agg(sum($"total_amount").alias("mon"))
      .withColumn("rk",dense_rank().over(Window.partitionBy($"region_id").orderBy($"mon".desc)))
      .where($"rk"<4)
      .withColumn("p1",lead($"province_id",1).over(Window.partitionBy($"region_id").orderBy($"rk")))
      .withColumn("p2",lead($"province_id",2).over(Window.partitionBy($"region_id").orderBy($"rk")))
      .withColumn("n1",lead($"province_name",1).over(Window.partitionBy($"region_id").orderBy($"rk")))
      .withColumn("n2",lead($"province_name",2).over(Window.partitionBy($"region_id").orderBy($"rk")))
      .withColumn("mon",sort_array(collect_set(round($"mon",0)).over(Window.partitionBy($"region_id")),false))
      .na.drop()
      .select(
        $"region_id".alias("regionid")
        ,$"region_name".alias("regionname")
        ,concat_ws(",",$"province_id",$"p1",$"p2").alias("provinceids")
        ,concat_ws(",",$"province_name",$"n1",$"n2").alias("provincenames")
        ,concat_ws(",",$"mon").alias("provinceamount")
      )

    mmm.writemysql(dfv,"shtd_result.regiontopthree")

    spark.close()
  }

}
