package dwd

import hudi.hhh
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.types.TimestampType

object dwd1 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_ods = spark.table("ods_ds_hudi.user_info")
      .where($"etl_date"===lit("20231111"))
    val df_dwd = spark.table("dwd_ds_hudi.dim_user_info")

    val dfv = df_ods
      .withColumn("dwd_insert_user", lit("user1"))
      .withColumn("dwd_insert_time", from_unixtime(unix_timestamp()).cast(TimestampType))
      .withColumn("dwd_modify_user", lit("user1"))
      .withColumn("dwd_modify_time", from_unixtime(unix_timestamp()).cast(TimestampType))
      .unionByName(df_dwd)
      .withColumn("etl_date", lit("20231111"))
      .withColumn("rk", dense_rank().over(Window.partitionBy($"id").orderBy($"operate_time".desc)))
      .withColumn("dwd_insert_time", coalesce(
        lead($"dwd_insert_time", 1).over(Window.partitionBy($"id").orderBy($"operate_time".desc))
        , $"dwd_insert_time"
      ))
      .where($"rk" === lit(1))
      .drop("rk")

    hhh.writehudi(dfv,"id","operate_time","etl_date","dim_user_info","dwd_ds_hudi","/user/hive/warehouse/dwd_ds_hudi.db/dim_user_info")

    spark.sql("select count(id) from dwd_ds_hudi.dim_user_info").show()

    spark.close()
  }

}
