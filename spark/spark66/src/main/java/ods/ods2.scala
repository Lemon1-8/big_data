package ods

import hudi.hhh
import mysql.mmm
import org.apache.spark.sql.SparkSession

object ods2 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_mysql = mmm.readmysql(spark, "shtd_store.sku_info")
    val df_ods = spark.table("ods_ds_hudi.sku_info")
      .select(
        $"id".alias("i")
        , $"create_time".alias("time")
      )

    val df = df_mysql.join(df_ods, $"i" === $"id", "anti")
    val dfv = df_mysql
      .join(df_ods, $"i" === $"id")
      .where($"create_time" > $"time")
      .drop("i", "time")
      .unionByName(df)
      .withColumn("etl_date", lit("20231111"))
      .withColumn("id",$"id".cast("int"))
      .withColumn("spu_id",$"spu_id".cast("int"))
      .withColumn("tm_id",$"tm_id".cast("int"))
      .withColumn("category3_id",$"category3_id".cast("int"))
      .withColumn("price",$"price".cast("double"))
      .withColumn("weight",$"weight".cast("double"))

    hhh.writehudi(dfv, "id", "create_time", "etl_date", "sku_info", "ods_ds_hudi", "/user/hive/warehouse/ods_ds_hudi.db/sku_info")

    spark.sql("select count(id) from ods_ds_hudi.sku_info").show()

    spark.close()
  }

}
