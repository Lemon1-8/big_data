package click

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

object ccc {

  def readclick(sparkSession: SparkSession,table:String): DataFrame ={
    sparkSession.read.format("jdbc")
      .option("url","jdbc:clickhouse://192.168.36.20:8123")
      .option("driver","ru.yandex.clickhouse.ClickHouseDriver")
      .option("user","default")
      .option("password","123456")
      .option("dbtable",table)
      .load()
  }

  def writeclick(sparkSession: DataFrame,table:String): Unit ={
    sparkSession.write.format("jdbc")
      .option("url","jdbc:clickhouse://192.168.36.20:8123")
      .option("driver","ru.yandex.clickhouse.ClickHouseDriver")
      .option("user","default")
      .option("password","123456")
      .option("dbtable",table)
      .option("characterEncoding","uft8")
      .mode(SaveMode.Append)
      .save()
  }

}
