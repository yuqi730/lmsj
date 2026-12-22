package cn.edu.whu.spatialJoin.operator

import cn.edu.whu.spatialJoin.core.algorithms.HCurveSortable
import cn.edu.whu.spatialJoin.core.partitioning.SpatialPartitioner
import cn.edu.whu.spatialJoin.cost.PartProfile
import cn.edu.whu.spatialJoin.geom.EnvelopeNDLite
import org.apache.spark.HashPartitioner
import org.apache.spark.rdd.RDD
import org.locationtech.jts.geom.Envelope
import org.locationtech.jts.index.strtree.STRtree

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/** Only occupied cell statistics are collected. Full records remain on the executors. */
private[operator] object OverlayPartitions {
  case class Piece(left: Boolean, oid: Long, fragment: Int, bounds: Envelope,
                   bytes: Long, vertices: Int, wkb: Array[Byte], origin: OverlayGeometry.Origin = null)
  case class Layout(profiles: Array[PartProfile], records: RDD[(Int, Piece)])
  final class Cache(cfg: OverlayConfig) extends AutoCloseable {
    private val release = ArrayBuffer.empty[() => Unit]
    def keep[T](rdd: RDD[T]): RDD[T] = {
      release += (() => { rdd.unpersist(false); () })
      rdd.persist(cfg.storage)
    }
    def broadcast[T: scala.reflect.ClassTag](sc: org.apache.spark.SparkContext, value: T): org.apache.spark.broadcast.Broadcast[T] = {
      val ref = sc.broadcast(value)
      release += (() => ref.destroy())
      ref
    }
    override def close(): Unit = release.reverseIterator.foreach(_())
  }
  private case class Cell(id: Int, box: Envelope, previousLoad: Long = Long.MaxValue,
                          batch: Boolean = false)

  private class Side extends Serializable {
    var count, bytes, vertices, maxVertices = 0L
    var minVertices, minId = Long.MaxValue
    var maxId = Long.MinValue
    var minFragment = Int.MaxValue
    var maxFragment = Int.MinValue
    val bounds = new Envelope
    val histogram = new SpatialPartitioner.CibHistogramStats

    def canSubdivide: Boolean = minId < maxId || minFragment < maxFragment

    def add(p: Piece, box: Envelope): Unit = {
      count += 1
      bytes = Math.addExact(bytes, p.bytes)
      vertices += p.vertices
      minVertices = math.min(minVertices, p.vertices)
      maxVertices = math.max(maxVertices, p.vertices)
      minId = math.min(minId, p.oid)
      maxId = math.max(maxId, p.oid)
      minFragment = math.min(minFragment, p.fragment)
      maxFragment = math.max(maxFragment, p.fragment)
      bounds.expandToInclude(p.bounds)
      histogram.add(new EnvelopeNDLite(p.bounds), new EnvelopeNDLite(box))
    }

    def merge(other: Side): Unit = {
      count += other.count
      bytes = Math.addExact(bytes, other.bytes)
      vertices += other.vertices
      minVertices = math.min(minVertices, other.minVertices)
      maxVertices = math.max(maxVertices, other.maxVertices)
      minId = math.min(minId, other.minId)
      maxId = math.max(maxId, other.maxId)
      minFragment = math.min(minFragment, other.minFragment)
      maxFragment = math.max(maxFragment, other.maxFragment)
      bounds.expandToInclude(other.bounds)
      histogram.mergeInPlace(other.histogram)
    }
  }

  private class Stats(val cell: Cell, strategy: String) extends Serializable {
    val left, right = new Side
    val xAxis = cell.box.getWidth >= cell.box.getHeight
    val bins = if (strategy == "kdtree" || strategy == "lahilbert") new Array[Long](32) else Array.empty[Long]
    def loadBytes: Long = Math.addExact(left.bytes, right.bytes)
    def effective: Boolean = left.count > 0 && right.count > 0 && left.bounds.intersects(right.bounds)
    def add(p: Piece): Stats = {
      (if (p.left) left else right).add(p, cell.box)
      if (bins.nonEmpty) {
        val center = p.bounds.centre()
        val ratio = if (xAxis) (center.x - cell.box.getMinX) / cell.box.getWidth
                    else (center.y - cell.box.getMinY) / cell.box.getHeight
        bins(math.min(bins.length - 1, math.max(0, (ratio * bins.length).toInt))) += p.bytes
      }
      this
    }
    def merge(other: Stats): Stats = {
      left.merge(other.left)
      right.merge(other.right)
      bins.indices.foreach(i => bins(i) += other.bins(i))
      this
    }
    def profile(id: Int): PartProfile = {
      val pairs = SpatialPartitioner.estimateCibCandidatePairCount(left.histogram, right.histogram,
        left.count, right.count, cell.box.getArea == 0)
      new PartProfile(id, id.toString, new EnvelopeNDLite(cell.box), left.count, right.count,
        left.bytes, right.bytes, 0.0, 0.0, left.vertices, right.vertices,
        left.minVertices, right.minVertices, left.maxVertices, right.maxVertices)
        .withCandidatePairAwareIntensity(pairs, 0.0)
    }

    def children(start: Int, depthLimit: Boolean): Split = {
      val load = loadBytes
      require(left.canSubdivide || right.canSubdivide,
        s"One candidate pair needs $load bytes. Increase the partition or job budget, or pre-split the input.")
      val box = cell.box
      val pieces = if (depthLimit || cell.batch || load >= cell.previousLoad) Array.empty[Envelope]
      else if (bins.isEmpty) quadrants(box)
      else {
        // Approximate the load median from a compact axis histogram.
        var cumulative = 0L
        var i = 0
        val halfLoad = load / 2 + load % 2
        while (i < bins.length && cumulative < halfLoad) {
          cumulative += bins(i)
          i += 1
        }
        val fraction = (i - 0.5) / bins.length
        cut(box, xAxis, fraction)
      }
      if (pieces.length > 1)
        SpatialSplit(pieces.zipWithIndex.map { case (b, i) => Cell(start + i, b, load) })
      else {
        // Identical or ubiquitous MBRs cannot be separated spatially. Split just
        // one side by object/fragment range and replicate the other side.
        val splitLeft = left.canSubdivide && (!right.canSubdivide || left.bytes >= right.bytes)
        val side = if (splitLeft) left else right
        val byId = side.minId != side.maxId
        val lo = if (byId) side.minId else side.minFragment.toLong
        val hi = if (byId) side.maxId else side.maxFragment.toLong
        require(lo < hi, "Duplicate fragment identities in one leaf")
        BatchSplit(Array(Cell(start, box, load, true), Cell(start + 1, box, load, true)),
          splitLeft, byId, lo + (hi - lo) / 2)
      }
    }
  }

  private sealed trait Split extends Serializable {
    def cells: Array[Cell]
    def route(p: Piece): Iterator[Cell]
  }
  private case class SpatialSplit(cells: Array[Cell]) extends Split {
    def route(p: Piece): Iterator[Cell] = cells.iterator.filter(_.box.intersects(p.bounds))
  }
  private case class BatchSplit(cells: Array[Cell], left: Boolean, byId: Boolean, pivot: Long) extends Split {
    def route(p: Piece): Iterator[Cell] =
      if (p.left != left) cells.iterator
      else Iterator.single(cells(if ((if (byId) p.oid else p.fragment.toLong) <= pivot) 0 else 1))
  }

  private def cut(b: Envelope, x: Boolean, fraction: Double): Array[Envelope] = {
    val min = if (x) b.getMinX else b.getMinY
    val max = if (x) b.getMaxX else b.getMaxY
    val mid = min + (max - min) * fraction
    if (mid <= min || mid >= max) Array(b)
    else if (x) Array(new Envelope(min, mid, b.getMinY, b.getMaxY),
      new Envelope(mid, max, b.getMinY, b.getMaxY))
    else Array(new Envelope(b.getMinX, b.getMaxX, min, mid),
      new Envelope(b.getMinX, b.getMaxX, mid, max))
  }

  private def quadrants(b: Envelope): Array[Envelope] =
    cut(b, true, 0.5).flatMap(c => cut(c, false, 0.5))

  private case class GridAxis(lo: Double, hi: Double, side: Int) {
    private val length = hi - lo
    private def edge(i: Int, n: Int): Double =
      if (i == n) hi else lo + length * (i.toDouble / n)

    // Rounded edges can coincide on narrow axes. A zero-width cell at the
    // global maximum would own the same reference point as its neighbor.
    val size: Int = {
      var n = side
      while (n > 1 && (1 to n).exists(i => edge(i - 1, n) >= edge(i, n))) n /= 2
      n
    }

    def apply(i: Int): Double = edge(i, size)
    def locate(v: Double): Int =
      if (size == 1) 0 else math.max(0, math.min(size - 1, ((v - lo) / length * size).toInt))

    // Include adjacent cells for closed-edge routing and rounding at a cut.
    def candidates(min: Double, max: Double): Iterator[Int] =
      math.max(0, locate(min) - 1).to(math.min(size - 1, locate(max) + 1)).iterator
  }

  private case class Grid(domain: Envelope, side: Int) {
    private val x = GridAxis(domain.getMinX, domain.getMaxX, side)
    private val y = GridAxis(domain.getMinY, domain.getMaxY, side)

    def centerId(b: Envelope): Int = {
      val c = b.centre()
      x.locate(c.x) * y.size + y.locate(c.y)
    }
    def route(p: Piece): Iterator[(Cell, Piece)] = {
      val b = p.bounds
      if (!domain.intersects(b)) return Iterator.empty
      for {
        i <- x.candidates(b.getMinX, b.getMaxX)
        j <- y.candidates(b.getMinY, b.getMaxY)
        box = new Envelope(x(i), x(i + 1), y(j), y(j + 1))
        if box.intersects(b)
      } yield (Cell(i * y.size + j, box), p)
    }
  }

  /** The anchor is stored once. Right records query a packed STR R-tree of
    * actual anchor extents, which may extend outside the centroid cells. */
  private def packAnchors(anchors: RDD[(Int, Piece)], probes: RDD[Piece],
                          previous: Map[Int, Long], cache: Cache): RDD[(Cell, Piece)] = {
    val boxes = anchors.mapValues(p => new Envelope(p.bounds))
      .reduceByKey { (a, b) => a.expandToInclude(b); a }.collectAsMap()
    val nodes = boxes.iterator.map { case (id, b) =>
      id -> Cell(id, b, previous.getOrElse(id, Long.MaxValue))
    }.toMap
    // The index fanout only affects lookup. Its entries are candidate cells,
    // whose execution loads include the probes routed below.
    val directory = new STRtree()
    nodes.values.foreach(cell => directory.insert(cell.box, cell))
    directory.build()
    val index = cache.broadcast(anchors.context, directory)
    val lookup = cache.broadcast(anchors.context, nodes)
    val hits = probes.flatMap { p =>
      index.value.query(p.bounds).asScala.iterator.map(c => (c.asInstanceOf[Cell], p))
    }
    anchors.map { case (id, p) => (lookup.value(id), p) }.union(hits)
  }

  private def refine(active: RDD[(Cell, Piece)], splits: Map[Int, Split],
                     tree: Boolean, probes: RDD[Piece], cache: Cache): RDD[(Cell, Piece)] = {
    val rules = cache.broadcast(active.context, splits)
    val expanded = active.flatMap { case (parent, p) =>
      rules.value.get(parent.id).iterator.flatMap {
        case s: SpatialSplit if tree => Iterator.empty
        case s => s.route(p).map(c => (c, p))
      }
    }
    if (!tree || !splits.values.exists(_.isInstanceOf[SpatialSplit])) return expanded
    val anchors = active.filter(_._2.left).flatMap { case (parent, p) =>
      rules.value.get(parent.id).iterator.collect { case s: SpatialSplit =>
        val center = p.bounds.centre()
        val child = s.cells.find(_.box.covers(center)).get
        (child.id, p)
      }
    }
    val prev = splits.valuesIterator.flatMap(_.cells).map(c => (c.id, c.previousLoad)).toMap
    val packed = packAnchors(anchors, probes, prev, cache)
    // Repacking an R-tree must not double the Spark task count at every depth.
    val next = if (splits.values.exists(_.isInstanceOf[BatchSplit])) expanded.union(packed) else packed
    next.coalesce(active.getNumPartitions, shuffle = false)
  }

  private def hilbertOrder(stats: Array[Stats], domain: Envelope): Array[Stats] = {
    val sorter = new HCurveSortable(new EnvelopeNDLite(domain))
    val centers = stats.map(_.cell.box.centre())
    sorter.setPoints(Array(centers.map(_.x), centers.map(_.y)))
    stats.indices.sortWith((i, j) => sorter.compare(i, j) < 0).map(i => stats(i)).toArray
  }

  def build(pieces: RDD[Piece], domain: Envelope, bytes: Long, cfg: OverlayConfig,
            cache: Cache): Layout = {
    val sc = pieces.context
    if (domain.isNull) return Layout(Array.empty, sc.emptyRDD[(Int, Piece)])
    val order = cfg.order(bytes)
    val grid = Grid(domain, 1 << order)
    val tree = cfg.strategy == "rtree"
    val probes = pieces.filter(p => !p.left && domain.intersects(p.bounds))
    var active = if (tree) {
      val anchors = pieces.filter(p => p.left && domain.intersects(p.bounds)).map(p => (grid.centerId(p.bounds), p))
      packAnchors(anchors, probes, Map.empty, cache)
    } else pieces.flatMap(grid.route)
    val leaves = ArrayBuffer.empty[PartProfile]
    val levels = ArrayBuffer.empty[RDD[(Int, Piece)]]
    var depth = 0
    var done = false
    while (!done) {
      val current = cache.keep(active)
      // Spark's map-side combiner can spill when a task touches many sparse cells.
      val stats = current.map { case (cell, p) => (cell.id, (cell, p)) }
        .combineByKey[Stats](
          (v: (Cell, Piece)) => new Stats(v._1, cfg.strategy).add(v._2),
          (s: Stats, v: (Cell, Piece)) => s.add(v._2),
          (a: Stats, b: Stats) => a.merge(b))
        .values.filter(_.effective).collect().sortBy(_.cell.id)
      // All strategies share this decision. Only the placement of a cut
      // depends on the strategy. A load equal to the limit fits.
      val (heavy, ready) = stats.partition(_.loadBytes > cfg.threshold)
      val ordered = if (cfg.strategy == "lahilbert") hilbertOrder(ready, domain) else ready
      if (ordered.nonEmpty) {
        val retained = cache.broadcast(sc, ordered.map { s =>
          val id = leaves.size
          leaves += s.profile(id)
          (s.cell.id, id)
        }.toMap)
        levels += current.flatMap { case (cell, p) => retained.value.get(cell.id).map(id => (id, p)) }
      }
      println(s"Partitioning: order=$order depth=$depth accepted=${ready.length} overloaded=${heavy.length}")
      done = heavy.isEmpty
      if (!done) {
        var next = 0
        val splits = heavy.map { s =>
          val decision = s.children(next, cfg.maxDepth >= 0 && depth >= cfg.maxDepth)
          next = Math.addExact(next, decision.cells.length)
          (s.cell.id, decision)
        }.toMap
        active = refine(current, splits, tree, probes, cache)
        depth += 1
      }
    }
    val maxLeafBytes = leaves.iterator.map(_.getTotalMemoryLoadBytes)
      .foldLeft(0L)((a, b) => math.max(a, b))
    require(maxLeafBytes <= cfg.threshold,
      s"${cfg.strategy} leaf load $maxLeafBytes exceeds the effective limit ${cfg.threshold} bytes")
    println(s"Partition load: strategy=${cfg.strategy} leaves=${leaves.size} maxLeafBytes=$maxLeafBytes thresholdBytes=${cfg.threshold}")
    val records = if (levels.isEmpty) sc.emptyRDD[(Int, Piece)]
      else sc.union(levels).partitionBy(new HashPartitioner(leaves.size))
    Layout(leaves.toArray, records)
  }
}
