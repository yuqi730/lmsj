package cn.edu.whu.spatialJoin.operator

import cn.edu.whu.spatialJoin.execution.{JobExecutionResult, JobGroup, JobQueueExecutionPlan}
import cn.edu.whu.spatialJoin.geom.IFeature
import cn.edu.whu.spatialJoin.io.OverlaySink
import cn.edu.whu.spatialJoin.operator.OverlayGeometry._
import cn.edu.whu.spatialJoin.operator.OverlayPartitions.{Cache, Layout}
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.api.java.JavaSparkContext
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types._
import org.locationtech.jts.geom.{Envelope, Geometry}
import org.locationtech.jts.io.WKBWriter

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import scala.collection.JavaConverters._

/** Engineering pipeline. All geometry data, including intermediate results,
  * stays in Spark partitions. The driver receives cell profiles and job counts. */
object OverlayExecution {
  private type Layer = RDD[(Long, Source)]
  private case class Output(left: Origin, right: Origin, geometry: Geometry,
                            leftFragment: String, rightFragment: String)
  private case class Summary(bounds: Envelope, bytes: Long, count: Long, srid: Int) {
    def combine(b: Summary): Summary = {
      require(srid == b.srid, s"Mixed input SRIDs $srid and ${b.srid}. Reproject before running.")
      val extent = new Envelope(bounds)
      extent.expandToInclude(b.bounds)
      Summary(extent, Math.addExact(bytes, b.bytes), count + b.count, srid)
    }
  }

  private def source(features: RDD[IFeature], field: Option[String], includeAttrs: Boolean, cache: Cache): Layer = {
    val layer = cache.keep(features.zipWithUniqueId().mapPartitions { records =>
      val json = if (includeAttrs) Some(new ObjectMapper()) else None
      records.map { case (feature, oid) =>
        val attributes = new java.util.LinkedHashMap[String, Any]()
        if (includeAttrs || field.isDefined) feature.iNonGeomJ.asScala.foreach { index =>
          val i = index.intValue()
          val name = Option(feature.getName(i)).filter(_.nonEmpty).getOrElse(s"field_$i")
          if (includeAttrs || field.contains(name)) attributes.put(name, feature.get(i))
        }
        val id = field match {
          case Some(name) => Option(attributes.get(name)).map(_.toString).filter(_.trim.nonEmpty)
            .getOrElse(throw new IllegalArgumentException(s"Missing or empty source ID in '$name'"))
          case None => oid.toString
        }
        val origin = Origin(id, json.map(_.writeValueAsString(attributes)).orNull)
        (oid, Source(origin, standard(feature.getGeometry)))
      }
    })
    if (field.isDefined) {
      val duplicate = layer.values.map(r => (r.origin.key, 1L)).reduceByKey(_ + _).filter(_._2 > 1).take(1)
      require(duplicate.isEmpty, s"Non-unique source ID in ${field.get}: ${duplicate.head._1}")
    }
    layer
  }

  private def summarize(layer: Layer): Summary = {
    val parts = layer.values.mapPartitions { entries =>
      entries.map { row =>
        val g = row.geometry
        Summary(g.getEnvelopeInternal, IFeature.estimateMaterializedGeometryHeap(g).toLong, 1L, g.getSRID)
      }.reduceOption((a,b) => a.combine(b)).iterator
    }
    parts.collect().reduceOption((a,b) => a.combine(b)).getOrElse(new Summary(new Envelope, 0L, 0L, 0))
  }

  private def schedule(op: SpatialJoinOperator, cfg: OverlayConfig, layout: Layout, domain: Envelope,
                       cache: Cache): (JobQueueExecutionPlan, java.util.List[JobExecutionResult], RDD[Hit]) = {
    val profiles = op.scorePartitionProfiles(layout.profiles.toList.asJava)
    val planner = op.createJobPlanner()
    val plan = planner.buildJobPlan(profiles)
    val sc = layout.records.context
    if (profiles.isEmpty)
      return (plan, java.util.Collections.emptyList[JobExecutionResult](), sc.emptyRDD[Hit])
    val boxes = cache.broadcast(sc, layout.profiles.map { profile =>
      val e = profile.getEnvelope
      new Envelope(e.getMinCoord(0), e.getMaxCoord(0), e.getMinCoord(1), e.getMaxCoord(1))
    })
    val hits = cache.keep(layout.records.mapPartitionsWithIndex { (id, it) =>
      scan(it, boxes.value(id), domain, cfg)
    })
    def runJob(group: JobGroup): JobExecutionResult = {
      val ids = group.getPartitionIds
      sc.setJobGroup(s"overlay-${group.getJobId}", "LMSJ " + cfg.operation, interruptOnCancel = true)
      try {
        val counts = sc.runJob(hits, (it: Iterator[Hit]) => it.foldLeft(0L)((n, _) => n + 1L), ids.toSeq)
        new JobExecutionResult(group.getJobId, group.getComplexityType, ids,
          ids.map(i => profiles.get(i).getLeftFeatureCount).sum,
          ids.map(i => profiles.get(i).getRightFeatureCount).sum,
          group.getTotalMemoryLoadBytes, counts.sum)
      } finally sc.clearJobGroup()
    }
    val jobs = if (op.getJobExecutionMode == "sequential") plan.getJobGroups.asScala.map(runJob).asJava
    else {
      val dispatcher = op.createJobDispatcher()
      try dispatcher.dispatchResourceAware[JobExecutionResult](plan.getJobGroups,
        planner.getDispatchLoadBudgetBytes, (group: JobGroup) => runJob(group))
      finally dispatcher.close()
    }
    (plan, jobs, hits)
  }

  // Collapse spatial replicas only. Different fragment pairs may have the
  // same parent IDs or even the same boundary geometry.
  private def attachOrigins(hits: RDD[Hit], left: Layer, right: Layer): RDD[Output] =
    hits.map(h => ((h.left, h.right), h.geometry)).reduceByKey((a, _) => a)
      .map { case ((i, j), g) => (i.oid, (j.oid, i.label, j.label, g)) }
      .join(left.mapValues(_.origin))
      .map { case (_, ((j, l, r, g), a)) => (j, (a, l, r, g)) }
      .join(right.mapValues(_.origin))
      .map { case (_, ((a, l, r, g), b)) => Output(a, b, g, l, r) }


  private val schema = StructType(Seq(
    StructField("result_id", StringType, nullable = false),
    StructField("operation", StringType, nullable = false),
    StructField("left_id", StringType, nullable = false), StructField("right_id", StringType, nullable = false),
    StructField("left_attrs", StringType), StructField("right_attrs", StringType),
    StructField("srid", IntegerType, nullable = false),
    StructField("is_empty", BooleanType, nullable = false),
    StructField("wkb", BinaryType, nullable = false),
    StructField("source_pair_id", StringType, nullable = false),
    StructField("left_fragment_id", StringType), StructField("right_fragment_id", StringType)))

  private def rows(output: RDD[Output], cfg: OverlayConfig, namespace: String, srid: Int): RDD[Row] =
    output.mapPartitions { records =>
      val writer = new WKBWriter(2)
      val hash = MessageDigest.getInstance("SHA-256")
      val hex = (0 until 256).map(i => f"$i%02x").toArray
      def digest(key: String): String =
        hash.digest(key.getBytes(StandardCharsets.UTF_8)).iterator.map(b => hex(b & 255)).mkString
      val splitPolicy = Seq(cfg.split, cfg.before, cfg.during, cfg.splitDepth, cfg.maxFragments).mkString(":")
      records.flatMap { rec =>
        val geometry = dimension(rec.geometry, cfg.dimension)
        if (geometry.isEmpty && !cfg.keepEmpty) Iterator.empty
        else {
          val left = rec.left.key
          val right = rec.right.key
          // Length prefixes disambiguate IDs that contain separators.
          val key = Seq(namespace, cfg.operation, srid.toString, cfg.dimension.toString, left, right)
            .map(s => s.length.toString + ":" + s).mkString
          // Keep the original pair key stable across split policies. A fragment
          // row additionally identifies the two pieces, never a Spark task.
          val sourceId = digest(key)
          val id = if (rec.leftFragment == null && rec.rightFragment == null) sourceId
                   else digest(s"$sourceId:$splitPolicy:${rec.leftFragment}:${rec.rightFragment}")
          val g = if (geometry.isEmpty) geometry.getFactory.createGeometryCollection() else geometry
          Iterator.single(Row(id, cfg.operation, left, right, rec.left.attributes,
            rec.right.attributes, srid, geometry.isEmpty, writer.write(g),
            sourceId, rec.leftFragment, rec.rightFragment))
        }
      }
    }

  def run(op: SpatialJoinOperator, sc: JavaSparkContext): SpatialJoinResult = {
    val cfg = OverlayConfig(op)
    val options = op.getOptions
    val leftId = options.get("left-id").filter(_.nonEmpty)
    val rightId = options.get("right-id").filter(_.nonEmpty)
    val snapshot = options.getString("result-namespace", op.getLeftInputPath.length.toString + ":" + op.getLeftInputPath + op.getRightInputPath)
    // Transient numeric IDs must never suppress a real source ID in a later file delta.
    val namespace = if (leftId.isDefined && rightId.isDefined) snapshot
                    else java.util.UUID.randomUUID().toString + ":" + snapshot
    val existing = options.get("existing-results").filter(_.nonEmpty)
    require(existing.isEmpty || (cfg.format == "parquet" && cfg.operation != "intersects"),
      "--existing-results requires Parquet geometry output")
    require((cfg.format != "postgis" && existing.isEmpty) || (leftId.isDefined && rightId.isDefined),
      "Cross-run deduplication requires --left-id and --right-id for stable replay")
    val sink = if (cfg.operation == "intersects") None else Some(OverlaySink.resolve(cfg.format))
    val cache = new Cache(cfg)
    try {
      val includeAttrs = cfg.overlayCode.isDefined
      val left = source(op.readLeft(sc).rdd, leftId, includeAttrs, cache)
      val right = source(op.readRight(sc).rdd, rightId, includeAttrs, cache)
      val l = summarize(left)
      val r = summarize(right)
      require(l.count == 0 || r.count == 0 || l.srid == r.srid,
        s"Inputs have different SRIDs ${l.srid} and ${r.srid}. Reproject before running.")
      val srid = cfg.srid.getOrElse(if (l.count > 0) l.srid else r.srid)
      val domain = l.bounds.intersection(r.bounds)
      def pieces(layer: Layer, leftSide: Boolean) = layer.mapPartitions { records =>
        val writer = new WKBWriter(2)
        records.filter(_._2.geometry.getEnvelopeInternal.intersects(domain)).flatMap {
          case (id, src) => prepare(leftSide, id, src.geometry, cfg, writer)
        }
      }
      val layout = if (domain.isNull)
        Layout(Array.empty, sc.sc.emptyRDD[(Int, OverlayPartitions.Piece)])
      else {
        val all = cache.keep(pieces(left, leftSide = true).union(pieces(right, leftSide = false)))
        OverlayPartitions.build(all, domain, Math.addExact(l.bytes, r.bytes), cfg, cache)
      }
      val (plan, jobs, hits) = schedule(op, cfg, layout, domain, cache)
      val count = sink match {
        case None => hits.map(h => (h.left.oid, h.right.oid)).distinct().count()
        case Some(writer) =>
          val session = SparkSession.builder().config(sc.getConf).getOrCreate()
          val records = rows(attachOrigins(hits, left, right), cfg, namespace, srid)
          val all = session.createDataFrame(records, schema)
          val fresh = existing match {
            case None => all
            case Some(path) =>
              val known = session.read.parquet(path).select("result_id")
              all.join(known, Seq("result_id"), "left_anti")
          }
          fresh.persist(cfg.storage)
          val total = try {
            val n = fresh.count()
            writer.write(fresh, cfg.output)
            n
          } finally fresh.unpersist(false)
          println(s"Overlay output: ${cfg.format} ${cfg.output} rows=$total srid=$srid")
          total
      }
      SpatialJoinResult.fromPlan(op.getLeftInputPath, op.getRightInputPath,
        op.getLeftInputFormat, op.getRightInputFormat, cfg.operation, "engineering-" + cfg.strategy,
        l.count, r.count, count, plan, jobs)
    } finally cache.close()
  }
}
