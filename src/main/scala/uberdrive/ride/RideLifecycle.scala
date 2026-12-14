package uberdrive.ride

import uberdrive.domain.{RideStatus, Transition}
import uberdrive.location.DriverLocationStore

/** Moves accepted rides through the rest of the trip: en_route -> arrived -> in_progress ->
  * completed (or cancelled). When the trip ends the driver is freed in Postgres first, then put
  * back in the Redis available set.
  */
final class RideLifecycle(rides: RideRepository, locations: DriverLocationStore):

  def advance(rideId: Long, to: RideStatus): Either[String, Transition] =
    rides.transition(rideId, to).map { t =>
      t.releasedDriver.foreach(locations.markAvailable)
      t
    }
