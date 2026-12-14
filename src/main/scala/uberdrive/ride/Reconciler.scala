package uberdrive.ride

import uberdrive.location.DriverLocationStore

import scala.concurrent.duration.*

/** Repairs what a crash between the two stores leaves behind. Meant to run periodically (and at
  * startup).
  *
  * Running it concurrently with matching is safe: if it briefly re-lists a driver who was just
  * booked, the next offer to that driver is refused by Postgres, and the next run corrects the set.
  */
final class Reconciler(rides: RideRepository, locations: DriverLocationStore):

  /** Cancel rides stuck in matching/driver_assigned, then make the Redis available set match
    * Postgres. Returns the ids of the cancelled rides.
    */
  def run(stuckAfter: FiniteDuration = 2.minutes): List[Long] =
    val cancelled = rides.cancelStuckRides(stuckAfter)
    rebuildAvailability()
    cancelled

  /** Replace the Redis available set with the drivers Postgres says are free. */
  def rebuildAvailability(): Set[Int] =
    val free = rides.availableDriverIds()
    locations.replaceAvailable(free)
    free
