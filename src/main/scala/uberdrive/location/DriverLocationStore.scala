package uberdrive.location

import redis.clients.jedis.UnifiedJedis
import redis.clients.jedis.args.GeoUnit
import redis.clients.jedis.params.GeoSearchParam
import uberdrive.domain.{DriverKey, GeoPoint, NearbyDriver}

import scala.jdk.CollectionConverters.*

/** Deep dive 1, "Great" option: live driver locations in a Redis geo set.
  *
  * Three keys under `prefix`:
  *   - `<prefix>:locations` geo set (sorted set of 52-bit geohash scores). GEOADD overwrites, so it
  *     always holds each driver's latest position.
  *   - `<prefix>:last_seen` sorted set, score = epoch seconds of the driver's last update. Used to
  *     sweep drivers whose app stopped reporting.
  *   - `<prefix>:available` set of drivers who may be offered a ride. A fast filter only: Postgres
  *     decides who is really free (see `RideRepository`), and `Reconciler` rebuilds this set from it.
  *
  * Timestamps come from Redis's own clock (`TIME`) inside the scripts, not from the app server, so
  * several matching instances with skewed clocks still agree on who is stale.
  */
final class DriverLocationStore(redis: UnifiedJedis, prefix: String = "drivers"):
  val locationsKey: String = s"$prefix:locations"
  val lastSeenKey: String = s"$prefix:last_seen"
  val availableKey: String = s"$prefix:available"

  /** Record a GPS ping. Position and timestamp are written in one atomic script, so a driver is
    * never in the geo set without a matching last_seen entry because of this path.
    */
  def updateLocation(driverId: Int, at: GeoPoint): Unit =
    redis.eval(
      DriverLocationStore.UpdateScript,
      List(locationsKey, lastSeenKey).asJava,
      List(at.lng.toString, at.lat.toString, DriverKey(driverId)).asJava
    ): Unit

  def markAvailable(driverId: Int): Unit = redis.sadd(availableKey, DriverKey(driverId)): Unit

  def markUnavailable(driverId: Int): Unit = redis.srem(availableKey, DriverKey(driverId)): Unit

  /** Replace the available set with exactly `driverIds`, atomically, so a matcher never sees it
    * half-rebuilt.
    */
  def replaceAvailable(driverIds: Set[Int]): Unit =
    redis.eval(
      DriverLocationStore.ReplaceSetScript,
      List(availableKey).asJava,
      driverIds.toList.sorted.map(DriverKey(_)).asJava
    ): Unit

  /** Epoch seconds of the driver's last ping, by Redis's clock. */
  def lastSeen(driverId: Int): Option[Double] =
    Option(redis.zscore(lastSeenKey, DriverKey(driverId))).map(_.doubleValue)

  def isAvailable(driverId: Int): Boolean = redis.sismember(availableKey, DriverKey(driverId))

  def position(driverId: Int): Option[GeoPoint] =
    Option(redis.geopos(locationsKey, DriverKey(driverId)).get(0))
      .map(c => GeoPoint(c.getLongitude, c.getLatitude))

  /** Available drivers within `radiusKm` of `from`, nearest first.
    *
    * The search covers the whole radius before filtering on availability. Capping GEOSEARCH with
    * COUNT first would let `limit` busy drivers near the pickup hide free ones further out.
    */
  def nearbyAvailable(from: GeoPoint, radiusKm: Double, limit: Int): List[NearbyDriver] =
    val hits = redis
      .geosearch(
        locationsKey,
        new GeoSearchParam().fromLonLat(from.lng, from.lat).byRadius(radiusKm, GeoUnit.KM).withDist().asc()
      )
      .asScala
      .toList
    if hits.isEmpty then Nil
    else
      val members = hits.map(_.getMemberByString)
      val available = redis.smismember(availableKey, members*).asScala.map(_.booleanValue)
      hits
        .zip(available)
        .collect { case (hit, true) => hit }
        .flatMap(hit => DriverKey.unapply(hit.getMemberByString).map(NearbyDriver(_, hit.getDistance)))
        .take(limit)

  /** Remove drivers who are no longer reporting, from all three keys. Returns the removed ids.
    *
    * Two kinds of ghost are swept:
    *   1. last_seen older than `thresholdSeconds`;
    *   2. in the geo set with no last_seen entry at all (backfill, replay, bug), which a sweep that
    *      only walks last_seen would never find.
    *
    * Runs as one Lua script, so a ping that lands mid-sweep cannot be half-deleted. It walks the
    * whole geo set (O(N)); at real scale you would shard the keys by region and sweep per shard.
    */
  def cleanupStale(thresholdSeconds: Double): List[Int] =
    val removed = redis.eval(
      DriverLocationStore.CleanupScript,
      List(locationsKey, lastSeenKey, availableKey).asJava,
      List(thresholdSeconds.toString).asJava
    )
    removed.asInstanceOf[java.util.List[String]].asScala.toList.flatMap(DriverKey.unapply).sorted

  /** Delete all three keys. */
  def clear(): Unit = redis.del(locationsKey, lastSeenKey, availableKey): Unit

object DriverLocationStore:
  /** Redis server time as epoch seconds (with microseconds). */
  private val Now =
    """local t = redis.call('TIME')
      |local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
      |""".stripMargin

  private val UpdateScript =
    Now + """redis.call('GEOADD', KEYS[1], ARGV[1], ARGV[2], ARGV[3])
      |redis.call('ZADD', KEYS[2], now, ARGV[3])
      |return 1""".stripMargin

  private val ReplaceSetScript =
    """redis.call('DEL', KEYS[1])
      |for _, m in ipairs(ARGV) do
      |  redis.call('SADD', KEYS[1], m)
      |end
      |return #ARGV""".stripMargin

  private val CleanupScript =
    Now + """local stale = {}
      |for _, m in ipairs(redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', now - tonumber(ARGV[1]))) do
      |  stale[#stale + 1] = m
      |end
      |for _, m in ipairs(redis.call('ZRANGE', KEYS[1], 0, -1)) do
      |  if redis.call('ZSCORE', KEYS[2], m) == false then
      |    stale[#stale + 1] = m
      |  end
      |end
      |for _, m in ipairs(stale) do
      |  redis.call('ZREM', KEYS[1], m)
      |  redis.call('ZREM', KEYS[2], m)
      |  redis.call('SREM', KEYS[3], m)
      |end
      |return stale""".stripMargin
