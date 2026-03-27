package ods

import hudi.hhh
import mysql.mmm
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.TimestampType

object ods6 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_mysql = mmm.readmysql(spark, "shtd_store.order_detail")
      .withColumn("etl_date",lit("20231111"))
      .withColumn("id",$"id".cast("int"))
      .withColumn("order_id",$"order_id".cast("int"))
      .withColumn("sku_id",$"sku_id".cast("int"))
      .withColumn("source_id",$"source_id".cast("int"))
      .withColumn("order_price",$"order_price".cast("double"))

    hhh.writehudi(df_mysql,"id","create_time","etl_date","order_detail","ods_ds_hudi","/user/hive/warehouse/ods_ds_hudi.db/order_detail")

    spark.sql("select count(id) from ods_ds_hudi.order_detail").show()

    spark.close()
  }

}
