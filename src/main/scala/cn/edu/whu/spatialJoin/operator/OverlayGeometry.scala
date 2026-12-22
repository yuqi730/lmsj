package cn.edu.whu.spatialJoin.operator

import cn.edu.whu.spatialJoin.geom.{EnvelopeND, IFeature, PointND}
import cn.edu.whu.spatialJoin.operator.OverlayPartitions.Piece
import org.locationtech.jts.geom.{Envelope, Geometry, GeometryCollection, GeometryFactory, PrecisionModel}
import org.locationtech.jts.io.{WKBReader, WKBWriter}
import org.locationtech.jts.operation.overlayng.{OverlayNG, OverlayNGRobust}

import scala.collection.JavaConverters._
import scala.collection.mutable

private[operator] object OverlayGeometry {
  case class Origin(key: String, attributes: String)
  case class Source(origin: Origin, geometry: Geometry)
  // Each stage numbers actual children from 1. Zero means the stage kept
  // its input intact. The same piece has the same key in every spatial copy.
  case class Fragment(oid: Long, before: Int, during: Int, origin: Origin = null) {
    def label: String = if (before == 0 && during == 0) null else s"$before.$during"
  }
  case class Hit(left: Fragment, right: Fragment, geometry: Geometry)

  def standard(g: Geometry): Geometry = g match {
    case _: EnvelopeND => g.getFactory.toGeometry(g.getEnvelopeInternal)
    case _: PointND => g.getFactory.createPoint(g.getCoordinate)
    case _ => g
  }

  // JTS checks precision types by object identity. Kryo can deserialize a
  // copy of the FLOATING singleton, which JTS then treats as a zero-scale
  // fixed grid. Restore the factory only when that identity was lost.
  private def restorePrecision(g: Geometry): Geometry = {
    val pm = g.getPrecisionModel
    if (pm.isFloating || (pm.getType eq PrecisionModel.FIXED)) return g
    val model = if (pm.getType.toString == PrecisionModel.FLOATING_SINGLE.toString)
      new PrecisionModel(PrecisionModel.FLOATING_SINGLE)
    else if (pm.getType.toString == PrecisionModel.FIXED.toString)
      new PrecisionModel(pm.getScale)
    else new PrecisionModel()
    new GeometryFactory(model, g.getSRID, g.getFactory.getCoordinateSequenceFactory).createGeometry(g)
  }

  /** Keep the parent on a failed clip. Never publish a partial collection of children. */
  private def fragments(g: Geometry, limit: Int, cfg: OverlayConfig): Iterator[Geometry] = {
    if (g.getNumPoints <= limit) return Iterator.single(g)
    val pending = mutable.Queue((g, 0))
    val parts = mutable.ArrayBuffer.empty[Geometry]
    while (pending.nonEmpty) {
      val (current, depth) = pending.dequeue()
      val b = current.getEnvelopeInternal
      val center = b.centre()
      val children = if (depth >= cfg.splitDepth || current.getNumPoints <= limit ||
          pending.size + parts.size + 1 >= cfg.maxFragments || (b.getWidth == 0 && b.getHeight == 0)) Seq.empty
      else try {
        val shape = restorePrecision(current)
        for {
          (x1, x2) <- Seq((b.getMinX, center.x), (center.x, b.getMaxX)).distinct
          (y1, y2) <- Seq((b.getMinY, center.y), (center.y, b.getMaxY)).distinct
          clip = shape.getFactory.toGeometry(new Envelope(x1, x2, y1, y2))
          child = OverlayNGRobust.overlay(shape, clip, OverlayNG.INTERSECTION)
          if !child.isEmpty && child.getDimension == current.getDimension
        } yield dimension(child, current.getDimension)
      } catch {
        case _: org.locationtech.jts.geom.TopologyException => Seq.empty
      }
      if (children.size <= 1 || pending.size + parts.size + children.size > cfg.maxFragments)
        parts += current
      else children.foreach(c => pending.enqueue((c, depth + 1)))
    }
    parts.iterator
  }

  def prepare(left: Boolean, oid: Long, g: Geometry, cfg: OverlayConfig, writer: WKBWriter,
              origin: Origin = null): Iterator[Piece] = {
    // Direct writes need the original key and attributes in each routed copy.
    val originBytes = if (origin == null) 0L else
      128L + 2L * (origin.key.length.toLong + Option(origin.attributes).fold(0)(_.length))
    val parts = if (cfg.split == "before" || cfg.split == "both") fragments(g, cfg.before, cfg)
                else Iterator.single(g)
    parts.zipWithIndex.map { case (part, index) =>
      val bytes = writer.write(part)
      val load = IFeature.estimateMaterializedGeometryHeap(part).toLong + bytes.length + 96L + originBytes
      Piece(left, oid, if (part eq g) 0 else index + 1, part.getEnvelopeInternal, load, part.getNumPoints, bytes, origin)
    }
  }

  private def components(g: Geometry): Iterator[Geometry] = g match {
    case group: GeometryCollection =>
      (0 until group.getNumGeometries).iterator.flatMap(i => components(group.getGeometryN(i)))
    case _ => Iterator.single(g)
  }

  def dimension(g: Geometry, dim: Int): Geometry =
    if (dim < 0 || g.isEmpty) g
    else g.getFactory.buildGeometry(components(g).filter(_.getDimension == dim).toList.asJava)

  private def exact(a: Item, b: Item, cfg: OverlayConfig): Option[Hit] = {
    // A box-only false positive would emit all of A for A minus B. Check
    // membership before subtraction, even when empty outputs are requested.
    cfg.overlayCode match {
      case None =>
        if (a.geometry.intersects(b.geometry)) Some(Hit(a.id, b.id, null)) else None
      case Some(code) =>
        if (code != OverlayNG.INTERSECTION && !a.geometry.intersects(b.geometry)) None
        else {
          val result = OverlayNGRobust.overlay(a.geometry, b.geometry, code)
          if (result.isEmpty && !cfg.keepEmpty) None else Some(Hit(a.id, b.id, result))
        }
    }
  }

  private case class Item(id: Fragment, geometry: Geometry) {
    val box: Envelope = geometry.getEnvelopeInternal
  }

  /** Streaming plane sweep. Each activation only visits the unconsumed opposite
    * interval suffix. No candidate array proportional to the pair count is built. */
  def scan(records: Iterator[(Int, Piece)], box: Envelope, domain: Envelope,
           cfg: OverlayConfig): Iterator[Hit] = {
    val reader = new WKBReader()
    val left = mutable.ArrayBuffer.empty[Item]
    val right = mutable.ArrayBuffer.empty[Item]
    records.foreach { case (_, piece) =>
      val g = reader.read(piece.wkb)
      val items = if (cfg.split == "during" || cfg.split == "both") fragments(g, cfg.during, cfg)
                  else Iterator.single(g)
      val side = if (piece.left) left else right
      items.zipWithIndex.foreach { case (child, index) =>
        val local = if (child eq g) 0 else index + 1
        side += Item(Fragment(piece.oid, piece.fragment, local, piece.origin), child)
      }
    }
    if (left.isEmpty || right.isEmpty) return Iterator.empty
    val xAxis = (left.iterator ++ right.iterator).map(i => i.box.getWidth - i.box.getHeight).sum <= 0
    def lower(i: Item): Double = if (xAxis) i.box.getMinX else i.box.getMinY
    def upper(i: Item): Double = if (xAxis) i.box.getMaxX else i.box.getMaxY
    val a = left.toArray.sortBy(lower)
    val b = right.toArray.sortBy(lower)
    def owns(u: Item, v: Item): Boolean = {
      if (cfg.strategy == "rtree") return true
      val x = math.max(u.box.getMinX, v.box.getMinX)
      val y = math.max(u.box.getMinY, v.box.getMinY)
      box.covers(x, y) && (x < box.getMaxX || x == domain.getMaxX) &&
        (y < box.getMaxY || y == domain.getMaxY)
    }
    var i, j = 0
    val candidates = Iterator.continually(()).takeWhile(_ => i < a.length && j < b.length).flatMap { _ =>
      if (lower(a(i)) <= lower(b(j))) {
        val u = a(i)
        i += 1
        Iterator.range(j, b.length).takeWhile(k => lower(b(k)) <= upper(u)).map(k => (u, b(k)))
      } else {
        val v = b(j)
        j += 1
        Iterator.range(i, a.length).takeWhile(k => lower(a(k)) <= upper(v)).map(k => (a(k), v))
      }
    }
    candidates.filter { case (u, v) => u.box.intersects(v.box) && owns(u, v) }
      .flatMap { case (u, v) => exact(u, v, cfg).iterator }
  }
}
