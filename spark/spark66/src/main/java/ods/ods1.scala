package ods

import hudi.hhh
import mysql.mmm
import org.apache.spark.sql.SparkSession
import org.apache.spark.serializer.KryoRegistrator
import org.apache.spark.sql.types.TimestampType

object ods1 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_mysql = mmm.readmysql(spark, "shtd_store.user_info")
    val df_ods = spark.table("ods_ds_hudi.user_info")
      .select(
        $"id".alias("i")
        , greatest($"create_time", $"operate_time").alias("time")
      )

    val df = df_mysql.join(df_ods, $"i" === $"id", "anti")
    val dfv = df_mysql
      .join(df_ods, $"i" === $"id")
      .where(greatest($"create_time", $"operate_time") > $"time")
      .drop("i", "time")
      .unionByName(df)
      .withColumn("operate_time", coalesce($"operate_time", $"create_time"))
      .withColumn("etl_date", lit("20231111"))
      .withColumn("id",$"id".cast("int"))
      .withColumn("birthday",$"birthday".cast(TimestampType))
    //.orderBy($"id")
    //.show()

    hhh.writehudi(dfv, "id", "operate_time", "etl_date", "user_info", "ods_ds_hudi", "/user/hive/warehouse/ods_ds_hudi.db/user_info")

    spark.sql("select count(id) from ods_ds_hudi.user_info").show()

    spark.close()
  }

}
