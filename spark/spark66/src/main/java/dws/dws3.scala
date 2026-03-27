package dws

import click.ccc
import org.apache.spark.sql.SparkSession

object dws3 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df_in = spark.table("dwd_ds_hudi.fact_order_info")
    val df_re = spark.table("dwd_ds_hudi.dim_region")
    val df_pr = spark.table("dwd_ds_hudi.dim_province")

    val dfv = df_re
      .join(df_pr, df_pr("region_id") === df_re("id"))
      .join(df_in, df_in("province_id") === df_pr("id"))
      .withColumn("year", year(df_in("create_time")))
      .where($"year"===lit(2020))
      .withColumn("final_total_amount",$"final_total_amount".cast("int"))
      .withColumn("pr",expr("percentile(final_total_amount,0.5) over(partition by region_id,province_id)"))
      .withColumn("re",expr("percentile(final_total_amount,0.5) over(partition by region_id)"))
      .select(
        $"province_id".alias("provinceid")
        ,$"name".alias("provincename")
        ,$"region_id".alias("regionid").cast("int")
        ,$"region_name".alias("regionname")
        ,$"pr".alias("provincemedian")
        ,$"re".alias("regionmedian")
      )
      .distinct()

    ccc.writeclick(dfv,"shtd_result.nationmedian")
    ccc.readclick(spark,"shtd_result.nationmedian").orderBy($"regionid",$"provinceid").limit(5).show()


    spark.close()
  }

}
