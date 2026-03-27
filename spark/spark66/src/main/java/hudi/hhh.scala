package hudi

import org.apache.spark.sql.{DataFrame, SaveMode}
import org.apache.hudi.QuickstartUtils._
import org.apache.hudi.DataSourceWriteOptions._
import org.apache.hudi.config.HoodieWriteConfig._

object hhh {
  def writehudi(df:DataFrame,id:String,time:String,etl_date:String,table:String,basedata:String,path:String): Unit ={
    df.write.format("hudi")
      .options(getQuickstartWriteConfigs)
      .option(RECORDKEY_FIELD.key(),id)
      .option(PRECOMBINE_FIELD.key(),time)
      .option(PARTITIONPATH_FIELD.key(),etl_date)
      .option(TBL_NAME.key(),table)

      .option(HIVE_SUPPORT_TIMESTAMP,true)
      .option(HIVE_SYNC_ENABLED.key(),true)
      .option(HIVE_DATABASE.key(),basedata)
      .option(HIVE_TABLE.key(),table)
      .option(HIVE_PARTITION_FIELDS.key(),etl_date)
      .option(HIVE_URL.key(),"jdbc:hive2://192.168.36.7:10000")

      .mode(SaveMode.Append)
      .save(path)
  }

}
