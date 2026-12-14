package uberdrive.domain

/** A driver found by a proximity search, with distance from the search point. */
final case class NearbyDriver(driverId: Int, distanceKm: Double)

/** How a driver is named inside Redis sets: `driver:<id>`. */
object DriverKey:
  def apply(driverId: Int): String = s"driver:$driverId"
  def unapply(member: String): Option[Int] =
    member.stripPrefix("driver:").toIntOption.filter(_ => member.startsWith("driver:"))
