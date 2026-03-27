package dwd

import hudi.hhh
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.TimestampType

object dwd5 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val dfv = spark.table("ods_ds_hudi.order_info")
      .withColumn("dwd_insert_user", lit("user1"))
      .withColumn("dwd_insert_time", from_unixtime(unix_timestamp()).cast(TimestampType))
      .withColumn("dwd_modify_user", lit("user1"))
      .withColumn("dwd_modify_time", from_unixtime(unix_timestamp()).cast(TimestampType))
      .withColumn("etl_date", from_unixtime(unix_timestamp($"create_time"), "yyyyMMdd"))

    hhh.writehudi(dfv,"id","operate_time","etl_date","fact_order_info","dwd_ds_hudi","/user/hive/warehouse/dwd_ds_hudi.db/fact_order_info")

    spark.sql("select count(id) from dwd_ds_hudi.fact_order_info").show()

    spark.close()
  }

}
