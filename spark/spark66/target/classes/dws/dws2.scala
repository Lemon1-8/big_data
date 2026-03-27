package dws

import click.ccc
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

    val df_in = spark.table("dwd_ds_hudi.fact_order_info")
    val df_de = spark.table("dwd_ds_hudi.fact_order_detail")

    val df = df_in
      .join(df_de, df_de("order_id") === df_in("id"))
      .withColumn("time", from_unixtime(unix_timestamp(df_in("create_time")), "yyyy"))
      .where($"time" === lit("2020"))
      .select($"sku_id", $"sku_name", $"sku_num", $"order_price")

    val df_cnt = df
      .groupBy($"sku_id", $"sku_name")
      .agg(sum($"sku_num").alias("c"))
      .withColumn("r", dense_rank().over(Window.orderBy($"c".desc)))
      .select(
        $"sku_id".alias("i")
        , $"sku_name".alias("n")
        , $"c"
        , $"r"
      )

    val df_mon = df
      .withColumn("mon",$"sku_num"*$"order_price")
      .groupBy($"sku_id", $"sku_name")
      .agg(sum($"mon").alias("m"))
      .withColumn("k", dense_rank().over(Window.orderBy($"m".desc)))
      .select(
        $"sku_id".alias("d")
        , $"sku_name".alias("a")
        , $"m"
        , $"k"
      )

    val dfv = df_cnt
      .join(df_mon, $"r" === $"k")
      .select(
        $"i".alias("topquantityid")
        , $"n".alias("topquantityname")
        , $"c".alias("topquantity")
        , $"d".alias("toppriceid")
        , $"a".alias("toppricename")
        , $"m".alias("topprice")
        ,$"r".alias("sequence")
      )

    ccc.writeclick(dfv,"shtd_result.topten")
    ccc.readclick(spark,"shtd_result.topten")
      .show()

    spark.close()
  }

}
