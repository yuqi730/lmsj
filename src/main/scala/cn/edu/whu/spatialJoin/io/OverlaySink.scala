package cn.edu.whu.spatialJoin.io

import org.apache.spark.sql.{DataFrame, SaveMode}
import java.sql.{DriverManager, Types}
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
    case "postgis" => PostGIS
    case other => ServiceLoader.load(classOf[OverlaySink]).iterator().asScala
      .find(_.format.equalsIgnoreCase(other)).getOrElse(
        throw new IllegalArgumentException(s"No OverlaySink provider installed for '$other'"))
  }

  private object Parquet extends OverlaySink {
    override val format: String = "parquet"
    override def write(data: DataFrame, destination: String): Unit =
      data.write.mode(SaveMode.ErrorIfExists).parquet(destination)
  }

  /** Executor-local credentials. Replaying a committed batch is idempotent even
    * after a failed Spark task. The target table must already exist. */
  private object PostGIS extends OverlaySink {
    override val format: String = "postgis"
    override def write(data: DataFrame, destination: String): Unit = {
      require(destination.matches("[a-z_][a-z0-9_]*[.][a-z_][a-z0-9_]*"),
        "PostGIS output must be a lowercase schema.table")
      val sql = s"""INSERT INTO $destination
        (result_id, operation, left_id, right_id, left_attrs, right_attrs, geom,
         source_pair_id, left_fragment_id, right_fragment_id)
        VALUES (?, ?, ?, ?, CAST(? AS jsonb), CAST(? AS jsonb), ST_GeomFromWKB(?, ?), ?, ?, ?)
        ON CONFLICT (result_id) DO NOTHING"""
      data.rdd.foreachPartition { rows =>
        if (rows.hasNext) {
          Class.forName("org.postgresql.Driver")
          val url = sys.env("LMSJ_PG_URL")
          require(url.startsWith("jdbc:postgresql:"), "Expected a PostgreSQL JDBC URL")
          val connection = DriverManager.getConnection(url, sys.env("LMSJ_PG_USER"), sys.env("LMSJ_PG_PASSWORD"))
          try {
            connection.setAutoCommit(false)
            val statement = connection.prepareStatement(sql)
            try {
              rows.grouped(500).foreach { batch =>
                batch.foreach { row =>
                  Seq("result_id", "operation", "left_id", "right_id", "left_attrs", "right_attrs")
                    .zipWithIndex.foreach { case (name, idx) =>
                      val value = row.getAs[String](name)
                      if (value == null) statement.setNull(idx + 1, Types.VARCHAR)
                      else statement.setString(idx + 1, value)
                    }
                  statement.setBytes(7, row.getAs[Array[Byte]]("wkb"))
                  statement.setInt(8, row.getAs[Int]("srid"))
                  statement.setString(9, row.getAs[String]("source_pair_id"))
                  statement.setString(10, row.getAs[String]("left_fragment_id"))
                  statement.setString(11, row.getAs[String]("right_fragment_id"))
                  statement.addBatch()
                }
                statement.executeBatch()
                connection.commit()
              }
            } finally statement.close()
          } catch {
            case error: Exception =>
              connection.rollback()
              throw error
          } finally connection.close()
        }
      }
    }
  }
}
