package ods

import hudi.hhh
import mysql.mmm
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.TimestampType

object ods5 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_mysql = mmm.readmysql(spark, "shtd_store.order_info")
      .withColumn("etl_date",lit("20231111"))
      .withColumn("id",$"id".cast("int"))
      .withColumn("user_id",$"user_id".cast("int"))
      .withColumn("parent_order_id",$"parent_order_id".cast("int"))
      .withColumn("province_id",$"province_id".cast("int"))
      .withColumn("final_total_amount",$"final_total_amount".cast("double"))
      .withColumn("benefit_reduce_amount",$"benefit_reduce_amount".cast("double"))
      .withColumn("original_total_amount",$"original_total_amount".cast("double"))
      .withColumn("feight_fee",$"feight_fee".cast("double"))

    hhh.writehudi(df_mysql,"id","operate_time","etl_date","order_info","ods_ds_hudi","/user/hive/warehouse/ods_ds_hudi.db/order_info")

    spark.sql("select count(id) from ods_ds_hudi.order_info").show()

    spark.close()
  }

}
