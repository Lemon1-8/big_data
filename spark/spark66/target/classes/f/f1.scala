package f

import mysql.mmm
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window

object f1 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_in = mmm.readmysql(spark, "shtd_store.order_info")
    val df_sk = mmm.readmysql(spark, "shtd_store.sku_info")
    val df_de = mmm.readmysql(spark, "shtd_store.order_detail")

    val df = df_sk
      .join(df_de, df_de("sku_id") === df_sk("id"))
      .join(df_in, df_de("order_id") === df_in("id"))
      .select(
        $"user_id"
        , $"sku_id"
      )
      .distinct()

    df.withColumn("user_id", dense_rank().over(Window.orderBy($"user_id")) - 1)
      .withColumn("sku_id", dense_rank().over(Window.orderBy($"sku_id")) - 1)
      .orderBy($"user_id",$"sku_id")
      .limit(5)
      .foreach(r=>{
        println(r(0)+": "+r(1))
      })

    spark.close()
  }

}
