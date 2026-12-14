package uberdrive.ride

import uberdrive.domain.{GeoPoint, Ride, RideStatus, Transition}

import java.sql.{Connection, PreparedStatement, SQLException}
import java.util.Properties
import scala.concurrent.duration.FiniteDuration
import scala.util.Using
import scala.util.control.NonFatal

/** Durable ride state in PostgreSQL: the source of truth for who is driving whom.
  *
  * Every status change is a conditional UPDATE (`... WHERE status = <expected>`) that reports
  * whether it applied, so a stale caller can't overwrite a ride that has moved on. The unique index
  * `rides_one_active_ride_per_driver` (migration V2) rejects a second active ride for a driver,
  * whatever Redis believes.
  */
final class RideRepository(url: String, user: String, password: String):

  // Use the driver class directly: DriverManager only sees drivers registered from the caller's
  // classloader, which breaks under sbt's in-process test runner ("No suitable driver found").
  private val driver = new org.postgresql.Driver()
  private val props =
    val p = Properties()
    p.setProperty("user", user)
    p.setProperty("password", password)
    p

  private def withConnection[A](f: Connection => A): A =
    Using.resource(driver.connect(url, props))(f)

  private def inTransaction[A](f: Connection => A): A =
    withConnection { c =>
      c.setAutoCommit(false)
      try
        val result = f(c)
        c.commit()
        result
      catch
        case NonFatal(e) =>
          c.rollback() // on a fatal error, closing the connection makes Postgres roll back
          throw e
    }

  private def execute(c: Connection, sql: String)(bind: PreparedStatement => Unit): Int =
    Using.resource(c.prepareStatement(sql)) { ps => bind(ps); ps.executeUpdate() }

  /** Open and close a connection; throws if Postgres is unreachable. */
  def ping(): Unit = withConnection(_ => ())

  /** Create a ride that is already looking for a driver. A single insert, so a crash can't leave a
    * ride half-created in `requested`.
    */
  def create(riderId: Int, pickup: GeoPoint, dropoff: GeoPoint): Long =
    withConnection { c =>
      Using.resource(c.prepareStatement(
        """INSERT INTO rides (rider_id, status, pickup_location, dropoff_location)
          |VALUES (?, 'matching',
          |        ST_SetSRID(ST_MakePoint(?, ?), 4326),
          |        ST_SetSRID(ST_MakePoint(?, ?), 4326))
          |RETURNING id""".stripMargin
      )) { ps =>
        ps.setInt(1, riderId)
        ps.setDouble(2, pickup.lng); ps.setDouble(3, pickup.lat)
        ps.setDouble(4, dropoff.lng); ps.setDouble(5, dropoff.lat)
        Using.resource(ps.executeQuery()) { rs => rs.next(); rs.getLong(1) }
      }
    }

  /** Offer the ride to `driverId`: matching -> driver_assigned.
    *
    * Returns false if the ride is no longer matching, or if Postgres refuses because the driver
    * already has an active ride (unique index). The second case is what stops a double booking when
    * Redis is out of date.
    */
  def assign(rideId: Long, driverId: Int): Boolean =
    try
      withConnection { c =>
        execute(c,
          """UPDATE rides SET status = 'driver_assigned', driver_id = ?, assigned_at = NOW()
            |WHERE id = ? AND status = 'matching'""".stripMargin
        ) { ps => ps.setInt(1, driverId); ps.setLong(2, rideId) } == 1
      }
    catch case e: SQLException if e.getSQLState == RideRepository.UniqueViolation => false

  /** The driver declined or didn't answer in time: driver_assigned -> matching. */
  def unassign(rideId: Long, driverId: Int): Boolean =
    withConnection { c =>
      execute(c,
        """UPDATE rides SET status = 'matching', driver_id = NULL, assigned_at = NULL
          |WHERE id = ? AND status = 'driver_assigned' AND driver_id = ?""".stripMargin
      ) { ps => ps.setLong(1, rideId); ps.setInt(2, driverId) } == 1
    }

  /** The driver accepted: driver_assigned -> accepted, and the driver becomes busy, in one
    * transaction. Returns false (and changes nothing) if the ride isn't offered to this driver.
    */
  def accept(rideId: Long, driverId: Int): Boolean =
    inTransaction { c =>
      val accepted = execute(c,
        """UPDATE rides SET status = 'accepted', accepted_at = NOW()
          |WHERE id = ? AND status = 'driver_assigned' AND driver_id = ?""".stripMargin
      ) { ps => ps.setLong(1, rideId); ps.setInt(2, driverId) } == 1
      if accepted then
        execute(c, "UPDATE drivers SET status = 'busy' WHERE id = ?")(_.setInt(1, driverId)): Unit
      accepted
    }

  /** Move a ride along its lifecycle: en_route, arrived, in_progress, completed or cancelled.
    *
    * Locks the row, checks the move against [[RideStatus.canTransitionTo]], and stamps the matching
    * timestamp column. When a trip that held its driver ends, the driver is set back to available in
    * the same transaction. Driver assignment has its own methods ([[assign]], [[accept]],
    * [[unassign]]) because those need the driver id.
    */
  def transition(rideId: Long, to: RideStatus): Either[String, Transition] =
    if RideRepository.AssignmentStates.contains(to) then
      Left(s"use assign/accept/unassign to move a ride to ${to.db}")
    else
      inTransaction { c =>
        currentState(c, rideId, forUpdate = true) match
          case None => Left(s"ride $rideId not found")
          case Some((from, _)) if !from.canTransitionTo(to) => Left(s"invalid: ${from.db} -> ${to.db}")
          case Some((from, driverId)) =>
            val stamp = RideRepository.TimestampColumn.get(to).fold("")(col => s", $col = NOW()")
            execute(c, s"UPDATE rides SET status = ?$stamp WHERE id = ?") { ps =>
              ps.setString(1, to.db); ps.setLong(2, rideId)
            }: Unit
            val released = driverId.filter(_ => from.holdsDriver && !to.holdsDriver)
            released.foreach { d =>
              execute(c, "UPDATE drivers SET status = 'available' WHERE id = ? AND status = 'busy'")(
                _.setInt(1, d)
              ): Unit
            }
            Right(Transition(from, to, released))
      }

  private def currentState(c: Connection, rideId: Long, forUpdate: Boolean): Option[(RideStatus, Option[Int])] =
    val lock = if forUpdate then " FOR UPDATE" else ""
    Using.resource(c.prepareStatement(s"SELECT status, driver_id FROM rides WHERE id = ?$lock")) { ps =>
      ps.setLong(1, rideId)
      Using.resource(ps.executeQuery()) { rs =>
        Option.when(rs.next())((RideStatus.fromDb(rs.getString(1)), nullableInt(rs, 2)))
      }
    }

  // getObject instead of getInt + wasNull: wasNull reports on whichever column was read last,
  // which silently turned a NULL driver_id into Some(0).
  private def nullableInt(rs: java.sql.ResultSet, column: Int): Option[Int] =
    Option(rs.getObject(column, classOf[Integer])).map(_.intValue)

  def find(rideId: Long): Option[Ride] =
    withConnection { c =>
      Using.resource(c.prepareStatement("SELECT id, rider_id, driver_id, status FROM rides WHERE id = ?")) { ps =>
        ps.setLong(1, rideId)
        Using.resource(ps.executeQuery()) { rs =>
          Option.when(rs.next()) {
            Ride(rs.getLong(1), rs.getInt(2), nullableInt(rs, 3), RideStatus.fromDb(rs.getString(4)))
          }
        }
      }
    }

  /** Cancel rides nobody is driving forward: still matching, or offered to a driver, for longer
    * than `olderThan`. These are left behind when a matching instance crashes. Returns their ids.
    */
  def cancelStuckRides(olderThan: FiniteDuration): List[Long] =
    withConnection { c =>
      Using.resource(c.prepareStatement(
        """UPDATE rides SET status = 'cancelled', cancelled_at = NOW()
          |WHERE (status = 'matching' AND requested_at < NOW() - ? * INTERVAL '1 millisecond')
          |   OR (status = 'driver_assigned' AND assigned_at < NOW() - ? * INTERVAL '1 millisecond')
          |RETURNING id""".stripMargin
      )) { ps =>
        ps.setLong(1, olderThan.toMillis); ps.setLong(2, olderThan.toMillis)
        Using.resource(ps.executeQuery()) { rs =>
          Iterator.continually(rs).takeWhile(_.next()).map(_.getLong(1)).toList.sorted
        }
      }
    }

  /** Drivers who may take a ride: marked available and not on a trip. */
  def availableDriverIds(): Set[Int] =
    withConnection { c =>
      Using.resource(c.createStatement()) { st =>
        Using.resource(st.executeQuery(
          """SELECT d.id FROM drivers d
            |WHERE d.status = 'available'
            |  AND NOT EXISTS (
            |      SELECT 1 FROM rides r
            |      WHERE r.driver_id = d.id AND r.status IN ('accepted', 'en_route', 'arrived', 'in_progress'))
            |""".stripMargin
        )) { rs => Iterator.continually(rs).takeWhile(_.next()).map(_.getInt(1)).toSet }
      }
    }

  /** Last known driver positions stored in Postgres (seeded by db/init.sql). */
  def driverPositions(): List[(Int, GeoPoint)] =
    withConnection { c =>
      Using.resource(c.createStatement()) { st =>
        Using.resource(st.executeQuery(
          """SELECT driver_id, ST_X(location::geometry), ST_Y(location::geometry)
            |FROM driver_locations ORDER BY driver_id""".stripMargin
        )) { rs =>
          Iterator
            .continually(rs)
            .takeWhile(_.next())
            .map(r => (r.getInt(1), GeoPoint(r.getDouble(2), r.getDouble(3))))
            .toList
        }
      }
    }

  def delete(rideIds: Seq[Long]): Unit =
    if rideIds.nonEmpty then
      withConnection { c =>
        execute(c, "DELETE FROM rides WHERE id = ANY(?)") { ps =>
          ps.setArray(1, c.createArrayOf("bigint", rideIds.map(Long.box).toArray))
        }: Unit
      }

object RideRepository:
  private val UniqueViolation = "23505"

  private val AssignmentStates: Set[RideStatus] =
    Set(RideStatus.Requested, RideStatus.Matching, RideStatus.DriverAssigned, RideStatus.Accepted)

  private val TimestampColumn: Map[RideStatus, String] = Map(
    RideStatus.InProgress -> "pickup_at",
    RideStatus.Completed -> "dropoff_at",
    RideStatus.Cancelled -> "cancelled_at"
  )
