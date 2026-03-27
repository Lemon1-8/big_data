package f

import org.apache.spark.mllib.linalg.{DenseVector, Vectors}
import org.apache.spark.mllib.linalg.distributed.RowMatrix
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window

import scala.collection.mutable.ArrayBuffer

object f3 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().master("local")
      .config("hive.exec.dynamic.partition.mode", "nonstrict")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .enableHiveSupport().getOrCreate()
    import spark.implicits._
    import org.apache.spark.sql.functions._

    val df = spark.table("dwd_ds_hudi.skuMat")

    val seq = df.where($"user_id" === lit(0.0))
      .limit(1)
      .map(_.toSeq.map(_.toString.toDouble))
      .collect()(0)
    val skus = seq.slice(1, seq.length)

    val buy = new ArrayBuffer[Int]()
    val nobuy = new ArrayBuffer[Int]()

    skus.zipWithIndex.foreach(r=>{
      if(r._1.equals(0.0)){
        nobuy+=r._2
      }else{
        buy+=r._2
      }
    })

    val array = df.rdd.map(r => {
      Vectors.dense(r.toSeq.slice(1, r.length).map(_.toString.toDouble).toArray)
    }).collect()

    val matrix = new RowMatrix(spark.sparkContext.parallelize(array))
    val svd = matrix.computeSVD(5, true)

    val v = svd.V
    val toArray = v.rowIter.zipWithIndex.toArray
    val frame = spark.createDataset(toArray).toDF("vec", "id")

    val cos = spark.udf.register("cos", (v1: DenseVector, v2: DenseVector) => {
      1 - breeze.linalg.functions.cosineDistance(breeze.linalg.DenseVector(v1.toArray), breeze.linalg.DenseVector(v2.toArray))
    })

    frame.crossJoin(frame.withColumnRenamed("vec","vec2").withColumnRenamed("id","id2"))
      .withColumn("cos",cos($"vec",$"vec2"))
      .where($"id"=!=$"id2")
      .where($"id".isin(nobuy:_*)&&$"id2".isin(buy:_*))
      .groupBy($"id")
      .agg(avg($"cos").alias("cos"))
      .withColumn("rk",dense_rank().over(Window.orderBy($"cos".desc)))
      .orderBy($"rk")
      .limit(5)
      .foreach(r=>{
        println("相似度top"+r(2)+"(商品id："+r(0)+"，平均相似度："+r(1)+")")
      })

    spark.close()
  }

}
