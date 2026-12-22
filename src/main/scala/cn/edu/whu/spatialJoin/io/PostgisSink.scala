package cn.edu.whu.spatialJoin.io

import cn.edu.whu.spatialJoin.common.SpatialJoinOptions
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types.StructType

import java.nio.charset.StandardCharsets
import java.sql.{Connection, DriverManager, PreparedStatement}

/** Settings travel with the Spark task. Connections and credentials stay on the executor. */
private[spatialJoin] final case class PostgisSink(
    batchRows: Int = 500, batchBytes: Long = 2L * 1024 * 1024,
    connectionsPerExecutor: Int = 1, partitioned: Boolean = true,
    jdbcUrl: Option[String] = None, user: Option[String] = None,
    database: Option[String] = None) extends OverlaySink {
  override val format: String = "postgis"

  require(batchRows > 0, "--postgis-batch-rows must be positive")
  require(batchBytes > 0, "--postgis-batch-bytes must be positive")
  require(connectionsPerExecutor > 0, "--postgis-connections-per-executor must be positive")

  // Probe on a worker so the driver never needs database credentials.
  def checkDestination(table: String): String = {
    PostgisSink.validateTable(table)
    PostgisSink.withConnection(this) { connection =>
      val statement = connection.prepareStatement("SELECT current_database(), to_regclass(?) IS NOT NULL")
      try {
        statement.setString(1, table)
        val result = statement.executeQuery()
        try {
          require(result.next() && result.getBoolean(2), s"Missing PostGIS table $table")
          result.getString(1)
        } finally result.close()
      } finally statement.close()
    }
  }

  override def write(data: DataFrame, destination: String): Unit = {
    PostgisSink.validateTable(destination)
    val schema = data.schema
    data.rdd.foreachPartition { rows =>
      writePartition(rows, schema, destination)
      ()
    }
  }

  /** Consume this iterator once. Count emitted rows, including idempotent replays. */
  def writePartition(rows: Iterator[Row], schema: StructType, destination: String): Long = {
    PostgisSink.validateTable(destination)
    if (!rows.hasNext) return 0L
    val sql = s"""INSERT INTO $destination
      (result_id, operation, left_id, right_id, left_attrs, right_attrs, geom,
       source_pair_id, left_fragment_id, right_fragment_id)
      VALUES (?, ?, ?, ?, CAST(? AS jsonb), CAST(? AS jsonb), ST_GeomFromWKB(?, ?), ?, ?, ?)
      ON CONFLICT (result_id) DO NOTHING"""
    PostgisSink.withConnection(this) { connection =>
      connection.setAutoCommit(false)
      try {
        val stmt = connection.prepareStatement(sql)
        try insert(rows, schema, stmt, connection)
        finally stmt.close()
      } catch {
        case error: Throwable =>
          try connection.rollback() catch { case rollback: Throwable => error.addSuppressed(rollback) }
          throw error
      }
    }
  }

  private def insert(rows: Iterator[Row], schema: StructType,
                     stmt: PreparedStatement, connection: Connection): Long = {
    val text = Array("result_id", "operation", "left_id", "right_id", "left_attrs", "right_attrs",
      "source_pair_id", "left_fragment_id", "right_fragment_id").map(schema.fieldIndex)
    val geometry = schema.fieldIndex("wkb")
    val srid = schema.fieldIndex("srid")
    var pending = 0
    var bytes = 0L
    var total = 0L

    def flush(): Unit = if (pending > 0) {
      stmt.executeBatch()
      stmt.clearBatch()
      stmt.clearParameters()
      connection.commit()
      pending = 0
      bytes = 0L
    }

    rows.foreach { row =>
      val wkb = row.getAs[Array[Byte]](geometry)
      // Count the parameter payload, including JSON and the 4-byte SRID.
      var size = wkb.length.toLong + 4
      var i = 0
      while (i < text.length) {
        val value = row.getString(text(i))
        if (value != null) size += value.getBytes(StandardCharsets.UTF_8).length
        i += 1
      }
      if (size > batchBytes - bytes) flush()
      i = 0
      while (i < text.length) {
        stmt.setString(if (i < 6) i + 1 else i + 3, row.getString(text(i)))
        i += 1
      }
      stmt.setBytes(7, wkb)
      stmt.setInt(8, row.getInt(srid))
      if (size > batchBytes) {
        // A single geometry is indivisible. Never retain it alongside other rows.
        stmt.executeUpdate()
        stmt.clearParameters()
        connection.commit()
      } else {
        stmt.addBatch()
        pending += 1
        bytes += size
        if (pending >= batchRows || bytes >= batchBytes) flush()
      }
      total += 1
    }
    flush()
    total
  }
}

private[spatialJoin] object PostgisSink {
  def fromOptions(options: SpatialJoinOptions): PostgisSink = {
    val mode = options.getString("postgis-write-mode", "partition").trim.toLowerCase(java.util.Locale.ROOT)
    require(mode == "partition" || mode == "deferred", "--postgis-write-mode requires partition or deferred")
    val host = options.get("postgis-host").map(_.trim).filter(_.nonEmpty)
    val db = options.get("postgis-database").map(_.trim).filter(_.nonEmpty)
    require(host.isDefined == db.isDefined && (host.isDefined || !options.contains("postgis-port")),
      "Provide both --postgis-host and --postgis-database, or use LMSJ_PG_URL")
    val url = host.map { server =>
      val port = options.getInt("postgis-port", 5432)
      require(port >= 1 && port <= 65535, "Invalid PostGIS port")
      require(server.matches("[a-zA-Z0-9_.-]+|\\[[a-fA-F0-9:]+\\]") &&
        db.get.matches("[a-zA-Z0-9_.-]+"), "Use LMSJ_PG_URL for other host or database names")
      s"jdbc:postgresql://$server:$port/${db.get}"
    }
    PostgisSink(options.getInt("postgis-batch-rows", 500),
      options.getSizeAsBytes("postgis-batch-bytes", "2m"),
      options.getInt("postgis-connections-per-executor", 1), mode == "partition", url,
      options.get("postgis-user").filter(_.nonEmpty), db)
  }

  def validateTable(destination: String): Unit =
    require(destination.matches("[a-z_][a-z0-9_]*[.][a-z_][a-z0-9_]*"),
      "PostGIS output must be a lowercase schema.table")

  // One shared gate per executor JVM, across concurrent jobs and partition tasks.
  private var active = 0

  private def withConnection[T](sink: PostgisSink)(body: Connection => T): T = {
    synchronized {
      while (active >= sink.connectionsPerExecutor) wait()
      active += 1
    }
    try {
      Class.forName("org.postgresql.Driver")
      def setting(name: String): String = sys.env.getOrElse(name,
        throw new IllegalArgumentException(s"Missing $name on the Spark worker"))
      val url = sink.jdbcUrl.getOrElse(setting("LMSJ_PG_URL"))
      require(url.startsWith("jdbc:postgresql:"), "Expected a PostgreSQL JDBC URL")
      val user = sink.user.getOrElse(setting("LMSJ_PG_USER"))
      val connection = DriverManager.getConnection(url, user, setting("LMSJ_PG_PASSWORD"))
      try {
        require(sink.database.forall(_ == connection.getCatalog), "Executor connected to a different database")
        body(connection)
      } finally connection.close()
    } finally {
      synchronized {
        active -= 1
        notifyAll()
      }
    }
  }
}
