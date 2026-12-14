package uberdrive.domain

/** Ride states, matching the `rides.status` check constraint in db/init.sql. */
enum RideStatus(val db: String):
  case Requested extends RideStatus("requested")
  case Matching extends RideStatus("matching")
  case DriverAssigned extends RideStatus("driver_assigned")
  case Accepted extends RideStatus("accepted")
  case EnRoute extends RideStatus("en_route")
  case Arrived extends RideStatus("arrived")
  case InProgress extends RideStatus("in_progress")
  case Completed extends RideStatus("completed")
  case Cancelled extends RideStatus("cancelled")

  def canTransitionTo(next: RideStatus): Boolean = RideStatus.transitions(this).contains(next)

  /** The driver is on this trip (offer accepted), so they are busy until it ends. */
  def holdsDriver: Boolean = RideStatus.driverBusy.contains(this)

object RideStatus:
  import RideStatus.*

  /** Allowed moves, ported from the lab's trip-lifecycle notebook. */
  private val transitions: Map[RideStatus, Set[RideStatus]] = Map(
    Requested -> Set(Matching, Cancelled),
    Matching -> Set(DriverAssigned, Cancelled),
    DriverAssigned -> Set(Accepted, Matching, Cancelled), // Matching = declined or timed out
    Accepted -> Set(EnRoute, Cancelled),
    EnRoute -> Set(Arrived, Cancelled),
    Arrived -> Set(InProgress, Cancelled),
    InProgress -> Set(Completed), // can't cancel mid-trip
    Completed -> Set.empty,
    Cancelled -> Set.empty
  )

  private val driverBusy: Set[RideStatus] = Set(Accepted, EnRoute, Arrived, InProgress)

  def fromDb(s: String): RideStatus =
    values.find(_.db == s).getOrElse(throw IllegalArgumentException(s"unknown ride status '$s'"))

final case class Ride(id: Long, riderId: Int, driverId: Option[Int], status: RideStatus)

/** A status change that was applied. `releasedDriver` is set when the trip ended and freed them. */
final case class Transition(from: RideStatus, to: RideStatus, releasedDriver: Option[Int])
