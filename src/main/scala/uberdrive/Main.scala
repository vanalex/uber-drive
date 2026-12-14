package uberdrive

import redis.clients.jedis.JedisPooled
import uberdrive.config.Config
import uberdrive.db.Migrations
import uberdrive.domain.{GeoPoint, MatchResult, RideStatus}
import uberdrive.location.DriverLocationStore
import uberdrive.lock.DriverLock
import uberdrive.ride.{Reconciler, RideLifecycle, RideMatcher, RideRepository}

import scala.concurrent.duration.*

/** Walk-through of both options against the docker-compose stack. */
@main def demo(): Unit =
  val cfg = Config.fromEnv()
  println(s"== 0. Database migrations: ${Migrations.run(cfg)} applied")

  val redis = new JedisPooled(cfg.redisHost, cfg.redisPort)
  val rides = RideRepository(cfg.pgUrl, cfg.pgUser, cfg.pgPassword)
  val locations = DriverLocationStore(redis)
  val locks = DriverLock(redis)
  val reconciler = Reconciler(rides, locations)

  try
    println("== 1. Load positions into the Redis geo set; availability comes from Postgres")
    locations.clear()
    rides.driverPositions().foreach((id, at) => locations.updateLocation(id, at))
    val cancelled = reconciler.run()
    if cancelled.nonEmpty then println(s"   cancelled stuck rides: ${cancelled.mkString(", ")}")
    val downtown = GeoPoint(-122.4194, 37.7749)
    locations.nearbyAvailable(downtown, radiusKm = 5, limit = 5).foreach { d =>
      println(f"   driver:${d.driverId}%-3d ${d.distanceKm}%.2f km from downtown")
    }

    println("== 2. Stale-driver sweep (threshold 30 s)")
    println(s"   removed: ${locations.cleanupStale(thresholdSeconds = 30)} (everyone just reported)")

    println("== 3. Driver lock: two rides want driver 5")
    val first = locks.acquire(5, rideId = 100, ttl = 10.seconds)
    val second = locks.acquire(5, rideId = 200, ttl = 10.seconds)
    println(s"   ride 100 -> ${first.fold("refused")(t => s"locked (${t.value})")}")
    println(s"   ride 200 -> ${second.fold("refused, driver already locked")(_ => "locked")}")
    first.foreach(locks.release(5, _))

    println("== 4. Request a ride: downtown -> Mission (driver 1 declines, the rest accept)")
    val matcher = RideMatcher(locations, locks, rides, respond = (_, driverId) => driverId != 1)
    matcher.requestRide(riderId = 1, pickup = downtown, dropoff = GeoPoint(-122.4103, 37.7627)) match
      case MatchResult.Matched(rideId, driverId) =>
        println(s"   ride $rideId -> driver $driverId, status ${rides.find(rideId).map(_.status)}")
        println(s"   driver $driverId still available? ${locations.isAvailable(driverId)}")

        println("== 5. Drive the trip to the end; the driver is freed again")
        val lifecycle = RideLifecycle(rides, locations)
        for step <- List(RideStatus.EnRoute, RideStatus.Arrived, RideStatus.InProgress, RideStatus.Completed) do
          println(s"   ${lifecycle.advance(rideId, step).fold(err => s"refused: $err", t => s"${t.from.db} -> ${t.to.db}")}")
        println(s"   cancel a completed ride? ${lifecycle.advance(rideId, RideStatus.Cancelled).left.getOrElse("allowed")}")
        println(s"   driver $driverId available again? ${locations.isAvailable(driverId)}")
      case MatchResult.NoDriver(rideId) =>
        println(s"   ride $rideId cancelled: no driver accepted")
  finally redis.close()
