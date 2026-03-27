package aa

import org.apache.spark.sql.{SaveMode, SparkSession}

object p {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_us = spark.table("ods.user_info")
    val df_sk = spark.table("ods.sku_info")
    val df_in = spark.table("ods.order_info")
    val df_de = spark.table("ods.order_info")

    df_us.write.format("jdbc")
      .option("url","jdbc:mysql://127.0.0.1:3306")
      .option("driver","com.mysql.jdbc.Driver")
      .option("user","root")
      .option("password","123456")
      .option("dbtable","h.user_info")
      .option("characterEncoding","utf8")
      .mode(SaveMode.Append)
      .save()

    df_sk.write.format("jdbc")
      .option("url","jdbc:mysql://127.0.0.1:3306")
      .option("driver","com.mysql.jdbc.Driver")
      .option("user","root")
      .option("password","123456")
      .option("dbtable","h.sku_info")
      .option("characterEncoding","utf8")
      .mode(SaveMode.Append)
      .save()

    df_in.write.format("jdbc")
      .option("url","jdbc:mysql://127.0.0.1:3306")
      .option("driver","com.mysql.jdbc.Driver")
      .option("user","root")
      .option("password","123456")
      .option("dbtable","h.order_info")
      .option("characterEncoding","utf8")
      .mode(SaveMode.Append)
      .save()

    df_de.write.format("jdbc")
      .option("url","jdbc:mysql://127.0.0.1:3306")
      .option("driver","com.mysql.jdbc.Driver")
      .option("user","root")
      .option("password","123456")
      .option("dbtable","h.order_detail")
      .option("characterEncoding","utf8")
      .mode(SaveMode.Append)
      .save()

    spark.close()
  }

}
