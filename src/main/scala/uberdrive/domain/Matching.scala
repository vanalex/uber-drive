package uberdrive.domain

enum MatchResult:
  case Matched(rideId: Long, driverId: Int)
  case NoDriver(rideId: Long)

/** Sends a ride offer to a driver and returns whether they accepted. In production this is a push
  * notification plus a wait (deep dive 5 puts it in a durable workflow); here it is a plain call.
  */
type DriverResponder = (rideId: Long, driverId: Int) => Boolean
