package mysql

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

object mmm {
  def readmysql(sparkSession: SparkSession,table:String): DataFrame ={
    sparkSession.read.format("jdbc")
      .option("url","jdbc:mysql://192.168.36.7:3306")
      .option("driver","com.mysql.jdbc.Driver")
      .option("user","root")
      .option("password","123456")
      .option("dbtable",table)
      .load()
  }
  def writemysql(sparkSession: DataFrame,table:String): Unit ={
    sparkSession.write.format("jdbc")
      .option("url","jdbc:mysql://192.168.36.7:3306")
      .option("driver","com.mysql.jdbc.Driver")
      .option("user","root")
      .option("password","123456")
      .option("dbtable",table)
      .option("characterEncoding","uft8")
      .mode(SaveMode.Append)
      .save()
  }
}
