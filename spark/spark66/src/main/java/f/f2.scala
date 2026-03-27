package f

import mysql.mmm
import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.expressions.Window

object f2 {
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
      .withColumn("user_id", dense_rank().over(Window.orderBy($"user_id")) - 1)
      .withColumn("sku_id", dense_rank().over(Window.orderBy($"sku_id")) - 1)
      .withColumn("sku_id",concat(lit("sku_id"),$"sku_id"))

    import org.apache.spark.sql.functions._
    val sku = df.select($"sku_id")
      .distinct()
      .orderBy(split($"sku_id", "id")(1).cast("int"))
      .map(_ (0).toString)
      .collect()

    val dfv = df.groupBy($"user_id")
      .pivot($"sku_id", sku)
      .agg(lit(1.0))
      .na.fill(0.0)
      .withColumn("user_id", $"user_id".cast("double"))

    dfv.write.format("hive")
      .mode(SaveMode.Append)
      .saveAsTable("dwd_ds_hudi.skuMat")

    val array = dfv
      .orderBy($"user_id")
      .limit(1)
      .select(
        $"user_id"
        , $"sku_id0"
        , $"sku_id1"
        , $"sku_id2"
        , $"sku_id3"
      )
      .map(_.toSeq.mkString(","))
      .collect()

    println(array.mkString)

    spark.close()
  }

}
