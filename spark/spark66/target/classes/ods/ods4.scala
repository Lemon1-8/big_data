package ods

import hudi.hhh
import mysql.mmm
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.TimestampType

object ods4 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_mysql = mmm.readmysql(spark, "shtd_store.base_region")
      .withColumn("create_time",from_unixtime(unix_timestamp()).cast(TimestampType))
      .withColumn("etl_date",lit("20231111"))

    hhh.writehudi(df_mysql,"id","create_time","etl_date","base_region","ods_ds_hudi","/user/hive/warehouse/ods_ds_hudi.db/base_region")

    spark.sql("select count(id) from ods_ds_hudi.base_region").show()

    spark.close()
  }

}
