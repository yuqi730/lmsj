package cn.edu.whu.spatialJoin.operator

import cn.edu.whu.spatialJoin.common.SpatialJoinConstants
import org.apache.spark.storage.StorageLevel
import org.locationtech.jts.operation.overlayng.OverlayNG

import java.util.Locale

/** Parameters shared by the distributed partitioner and geometry operators. */
private[operator] case class OverlayConfig(
    operation: String, strategy: String, threshold: Long, base: Int, initialOrder: Option[Int],
    maxOrder: Int, maxCells: Int, maxDepth: Int, split: String, before: Int, during: Int,
    maxFragments: Int, splitDepth: Int, keepEmpty: Boolean, dimension: Int,
    srid: Option[Int], output: String, format: String, storage: StorageLevel) {

  val overlayCode: Option[Int] = OverlayConfig.pairOperations.get(operation)

  def order(bytes: Long): Int = {
    val cells = if (bytes <= 0) 1L else (bytes - 1) / threshold + 1
    val bits = 64 - java.lang.Long.numberOfLeadingZeros(cells - 1)
    val automatic = if (base == 2) bits else (bits + 1) / 2
    val limit = math.min(maxOrder, (31 - Integer.numberOfLeadingZeros(maxCells)) / 2)
    require(initialOrder.forall(o => o >= 0 && o <= limit),
      s"Explicit initial order exceeds the configured grid cap (0..$limit)")
    initialOrder.getOrElse(math.min(automatic, limit))
  }
}

private[operator] object OverlayConfig {
  // New pairwise geometry operations plug in here and share the scheduled
  // scan, fragment identities and output sinks. Layer-wide dissolves do not.
  private val pairOperations = Map(
    "intersection" -> OverlayNG.INTERSECTION,
    "difference" -> OverlayNG.DIFFERENCE,
    "symmetric-difference" -> OverlayNG.SYMDIFFERENCE)

  def apply(op: SpatialJoinOperator): OverlayConfig = {
    val o = op.getOptions
    def key(name: String, default: String): String =
      o.getString(name, default).trim.toLowerCase(Locale.ROOT)
    val operation = key("operation", "intersects")
    val strategy = key("partition-strategy", "quadtree")
    val path = o.getString("output-path", "").trim
    val base = o.getInt("initial-order-base", 2)
    val order = key("initial-order", "auto")
    val maxOrder = o.getInt("max-initial-order", 8)
    val cap = o.getInt("max-initial-cells", 65536)
    val maxDepth = o.getInt(SpatialJoinConstants.LAHilbert.MAX_REFINEMENT_DEPTH, -1)
    val split = key("split-mode", if (op.isPrePartitionSplitEnabled) "before" else "off")
    val before = o.getInt("split-threshold", op.getSimplificationThreshold)
    val during = o.getInt("compute-split-threshold", before)
    val bytes = o.getSizeAsBytes("partition-size",
      o.getSizeAsBytes(SpatialJoinConstants.LAHilbert.PARTITION_BYTES, "128m"))
    val dim = o.getInt("output-dimension", -1)
    val srid = o.get("srid").map(_.toInt)
    require(operation != "union" && operation != "dissolve-union",
      s"$operation is reserved for future support")
    require(operation == "intersects" || pairOperations.contains(operation), s"Unsupported operation $operation")
    require(Set("quadtree", "kdtree", "rtree", "lahilbert").contains(strategy),
      s"Unsupported partition strategy $strategy")
    require(operation == "intersects" || path.nonEmpty, "Geometry operations require --output-path")
    require(operation != "intersects" || path.isEmpty, "Use intersection for geometry output")
    require(Set("before", "during", "both", "off").contains(split), s"Unknown split mode $split")
    require(before > 0 && during > 0 && op.getPrePartitionSplitMaxFragments > 0 &&
      op.getPrePartitionSplitMaxDepth >= 0, "Invalid geometry split limits")
    require(base == 2 || base == 4, "initial-order-base must be 2 or 4")
    require(maxOrder >= 0 && maxOrder <= 15 && cap > 0 && maxDepth >= -1, "Invalid partition limits")
    require(bytes > 0 && srid.forall(_ >= 0) && dim >= -1 && dim <= 2, "Invalid size, SRID or dimension")
    require(op.getPartitionIntensityMode == "ci-hybrid", "Engineering mode requires ci-hybrid")
    val storage = op.getWorkingSetMode match {
      case "memory" => StorageLevel.MEMORY_AND_DISK_SER
      case "disk-hybrid" | "auto" => StorageLevel.DISK_ONLY
      case mode => throw new IllegalArgumentException(s"Unknown working set: $mode")
    }
    val planner = op.createJobPlanner()
    val budget = math.min(planner.getJobMemoryBudgetBytes, planner.getDispatchLoadBudgetBytes)
    val config = OverlayConfig(operation, strategy, math.min(bytes, budget), base,
      if (order == "auto") None else Some(order.toInt), maxOrder, cap, maxDepth,
      split, before, during, op.getPrePartitionSplitMaxFragments, op.getPrePartitionSplitMaxDepth,
      o.getBoolean("keep-empty-geometry", false), dim, srid, path, key("output-format", "parquet"), storage)
    config.order(0)
    println(s"Engineering: $operation $strategy threshold=$bytes effective=${config.threshold} " +
      s"base=$base split=$split before=$before during=$during storage=$storage")
    config
  }
}
