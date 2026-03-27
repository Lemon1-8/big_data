package dwd

import hudi.hhh
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.TimestampType

object dwd3 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val dfv = spark.table("ods_ds_hudi.base_province")
      .withColumn("dwd_insert_user", lit("user1"))
      .withColumn("dwd_insert_time", from_unixtime(unix_timestamp()).cast(TimestampType))
      .withColumn("dwd_modify_user", lit("user1"))
      .withColumn("dwd_modify_time", from_unixtime(unix_timestamp()).cast(TimestampType))

    hhh.writehudi(dfv,"id","dwd_modify_time","etl_date","dim_province","dwd_ds_hudi","/user/hive/warehouse/dwd_ds_hudi.db/dim_province")

    spark.sql("select count(id) from dwd_ds_hudi.dim_province").show()

    spark.close()
  }

}
