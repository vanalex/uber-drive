package uberdrive

import uberdrive.domain.{DriverResponder, GeoPoint, MatchResult}
import uberdrive.location.DriverLocationStore
import uberdrive.lock.DriverLock
import uberdrive.ride.{Reconciler, RideLifecycle, RideMatcher}

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** Redis keys under a fresh prefix, plus drivers and rides created for one test and removed after. */
final class RideFixture(val prefix: String):
  val pickup = GeoPoint(-122.4194, 37.7749)
  val dropoff = GeoPoint(-122.4103, 37.7627)

  val locations = DriverLocationStore(TestEnv.redis, s"$prefix:drivers")
  val locks = DriverLock(TestEnv.redis, s"$prefix:lock:driver")
  val lifecycle = RideLifecycle(TestEnv.rides, locations)
  val reconciler = Reconciler(TestEnv.rides, locations)

  private val rideIds = ConcurrentLinkedQueue[Long]()
  private val driverIds = ConcurrentLinkedQueue[Int]()

  /** A driver in Postgres and in the Redis geo set; listed as available in Redis if `available`. */
  def newDriver(at: GeoPoint, available: Boolean = true): Int =
    val id = TestEnv.insertDriver(if available then "available" else "offline")
    driverIds.add(id)
    locations.updateLocation(id, at)
    if available then locations.markAvailable(id)
    id

  def newRide(riderId: Int = 1): Long =
    val id = TestEnv.rides.create(riderId, pickup, dropoff)
    rideIds.add(id)
    id

  /** A ride already accepted by `driverId`, written straight to Postgres. */
  def acceptedRide(driverId: Int): Long =
    val id = newRide()
    assert(TestEnv.rides.assign(id, driverId) && TestEnv.rides.accept(id, driverId))
    id

  def matcher(respond: DriverResponder, acceptWindow: FiniteDuration = 10.seconds): RideMatcher =
    RideMatcher(locations, locks, TestEnv.rides, respond, acceptWindow = acceptWindow)

  def request(m: RideMatcher, riderId: Int = 1): MatchResult =
    val result = m.requestRide(riderId, pickup, dropoff)
    rideIds.add(result match
      case MatchResult.Matched(r, _) => r
      case MatchResult.NoDriver(r)   => r
    )
    result

  def trackRide(id: Long): Unit = rideIds.add(id): Unit

  def cleanup(): Unit =
    TestEnv.rides.delete(rideIds.asScala.toSeq)
    driverIds.asScala.foreach(id => TestEnv.update("DELETE FROM drivers WHERE id = ?", id))
    TestEnv.dropKeys(prefix)

object RideFixture:
  def apply(): RideFixture =
    TestEnv.requireRedis()
    TestEnv.requirePostgres()
    new RideFixture(TestEnv.freshPrefix())
