package cn.edu.whu.spatialJoin.io

import org.apache.spark.sql.{DataFrame, SaveMode}
import java.util.ServiceLoader
import scala.collection.JavaConverters._

/** ServiceLoader extension point for GeoJSON, Shapefile and database writers.
  * The input has one row per result_id. Geometry is 2D OGC WKB plus SRID. */
trait OverlaySink {
  def format: String
  def write(data: DataFrame, destination: String): Unit
}

object OverlaySink {
  def resolve(format: String): OverlaySink = format match {
    case "parquet" => Parquet
    case "postgis" => PostgisSink()
    case other => ServiceLoader.load(classOf[OverlaySink]).iterator().asScala
      .find(_.format.equalsIgnoreCase(other)).getOrElse(
        throw new IllegalArgumentException(s"No OverlaySink provider installed for '$other'"))
  }

  private object Parquet extends OverlaySink {
    override val format: String = "parquet"
    override def write(data: DataFrame, destination: String): Unit =
      data.write.mode(SaveMode.ErrorIfExists).parquet(destination)
  }
}
