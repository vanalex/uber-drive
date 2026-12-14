package uberdrive.ride

import uberdrive.domain.{DriverResponder, GeoPoint, MatchResult, RideStatus}
import uberdrive.location.DriverLocationStore
import uberdrive.lock.DriverLock

import scala.concurrent.duration.*
import scala.util.control.NonFatal

/** Ties the two options together: find candidates in the Redis geo set, then offer the ride to one
  * driver at a time while holding that driver's lock.
  *
  * Who gets a driver is decided in Postgres. Redis (available set, lock) only narrows the candidates
  * and keeps two matchers from offering the same driver at once; every state change is a
  * conditional write in [[RideRepository]], and its unique index refuses a second active ride for a
  * driver even if Redis is out of date. Postgres is always written first, so a crash between the two
  * stores leaves Redis stale (which [[Reconciler]] repairs), never the database.
  */
final class RideMatcher(
    locations: DriverLocationStore,
    locks: DriverLock,
    rides: RideRepository,
    respond: DriverResponder,
    radiusKm: Double = 5.0,
    maxCandidates: Int = 10,
    acceptWindow: FiniteDuration = 10.seconds
):

  def requestRide(riderId: Int, pickup: GeoPoint, dropoff: GeoPoint): MatchResult =
    val rideId = rides.create(riderId, pickup, dropoff)
    try
      val candidates = locations.nearbyAvailable(pickup, radiusKm, maxCandidates)
      candidates.iterator.map(c => tryDriver(rideId, c.driverId)).collectFirst { case Some(d) => d } match
        case Some(driverId) => MatchResult.Matched(rideId, driverId)
        case None =>
          rides.transition(rideId, RideStatus.Cancelled): Unit
          MatchResult.NoDriver(rideId)
    catch
      case NonFatal(e) =>
        // Don't leave the ride stuck in matching. If this also fails (or the process dies),
        // Reconciler.cancelStuckRides picks it up.
        try rides.transition(rideId, RideStatus.Cancelled): Unit
        catch case NonFatal(cancelError) => e.addSuppressed(cancelError)
        throw e

  /** Offer `rideId` to `driverId` under the driver's lock. Returns the driver if they took it. */
  private def tryDriver(rideId: Long, driverId: Int): Option[Int] =
    locks.acquire(driverId, rideId, acceptWindow).flatMap { token =>
      try
        // The candidate list was read before we held anything, so re-check under the lock.
        // assign() is the authoritative check: Postgres refuses it if the driver is already on a
        // ride, even when Redis still lists them as available.
        if !locations.isAvailable(driverId) || !rides.assign(rideId, driverId) then None
        else if !respond(rideId, driverId) then
          rides.unassign(rideId, driverId): Unit
          None
        else if !locks.isHeldBy(driverId, token) then
          // Answered after the accept window: the offer has expired.
          rides.unassign(rideId, driverId): Unit
          None
        else if rides.accept(rideId, driverId) then
          locations.markUnavailable(driverId) // after the commit; Reconciler fixes it if we crash here
          Some(driverId)
        else None
      finally locks.release(driverId, token): Unit
    }
