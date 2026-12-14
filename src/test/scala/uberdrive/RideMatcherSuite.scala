package uberdrive

import uberdrive.domain.{GeoPoint, MatchResult, RideStatus}

import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, Executors}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters.*

class RideMatcherSuite extends munit.FunSuite:

  val fixture = FunFixture[RideFixture](_ => RideFixture(), _.cleanup())

  val near = GeoPoint(-122.4190, 37.7750)
  val mid = GeoPoint(-122.4089, 37.7837)
  val far = GeoPoint(-122.4378, 37.7594)

  fixture.test("the ride goes to the nearest driver who accepts; decliners are skipped") { f =>
    val decliner = f.newDriver(near)
    val taker = f.newDriver(mid)
    f.newDriver(far)
    val offered = ConcurrentLinkedQueue[Int]()
    val m = f.matcher { (_, d) => offered.add(d); d != decliner }

    val MatchResult.Matched(rideId, driverId) = f.request(m): @unchecked
    assertEquals(driverId, taker)
    assertEquals(offered.asScala.toList, List(decliner, taker))
    val ride = TestEnv.rides.find(rideId).get
    assertEquals(ride.status, RideStatus.Accepted)
    assertEquals(ride.driverId, Some(taker))
    assertEquals(TestEnv.driverStatus(taker), "busy", "Postgres records the driver as busy")
    assert(!f.locations.isAvailable(taker), "an assigned driver leaves the Redis available set")
    assert(f.locations.isAvailable(decliner), "a driver who declined stays available")
    assertEquals(f.locks.owner(taker), None, "the lock is released once the ride is accepted")
  }

  fixture.test("no available driver nearby cancels the ride") { f =>
    f.newDriver(GeoPoint(-122.3790, 37.6213)) // SFO, outside 5 km
    f.newDriver(near, available = false)
    val MatchResult.NoDriver(rideId) = f.request(f.matcher((_, _) => true)): @unchecked
    assertEquals(TestEnv.rides.find(rideId).map(_.status), Some(RideStatus.Cancelled))
  }

  fixture.test("a driver locked by another ride is skipped, not double-booked") { f =>
    val locked = f.newDriver(near)
    val free = f.newDriver(mid)
    val other = f.locks.acquire(locked, rideId = 999_999, ttl = 10.seconds).get
    val MatchResult.Matched(_, driverId) = f.request(f.matcher((_, _) => true)): @unchecked
    assertEquals(driverId, free)
    assert(f.locks.isHeldBy(locked, other), "the other ride's lock is untouched")
  }

  fixture.test("Postgres refuses a driver Redis wrongly lists as available") { f =>
    // Simulates a crash after Postgres booked the driver but before Redis was updated.
    val booked = f.newDriver(near)
    val free = f.newDriver(mid)
    f.acceptedRide(booked)
    assert(f.locations.isAvailable(booked), "precondition: Redis is out of date")

    val offered = ConcurrentLinkedQueue[Int]()
    val MatchResult.Matched(_, driverId) = f.request(f.matcher { (_, d) => offered.add(d); true }): @unchecked
    assertEquals(driverId, free)
    assertEquals(offered.asScala.toList, List(free), "the booked driver is never even offered the ride")
  }

  fixture.test("two riders racing for the only driver: exactly one gets them") { f =>
    val only = f.newDriver(near)
    // A slow answer keeps both requests in flight at once.
    val m = f.matcher { (_, _) => Thread.sleep(200); true }
    val pool = Executors.newFixedThreadPool(2)
    given ExecutionContext = ExecutionContext.fromExecutor(pool)
    val start = CountDownLatch(1)
    try
      val racers = List(1, 2).map(rider => Future { start.await(); f.request(m, rider) })
      start.countDown()
      val results = Await.result(Future.sequence(racers), 20.seconds)
      val matched = results.collect { case MatchResult.Matched(r, d) => (r, d) }
      assertEquals(matched.map(_._2), List(only))
      val holding = results
        .map { case MatchResult.Matched(r, _) => r; case MatchResult.NoDriver(r) => r }
        .flatMap(TestEnv.rides.find)
        .filter(_.driverId.contains(only))
      assertEquals(holding.map(_.id), matched.map(_._1), "the database agrees: one ride holds the driver")
    finally pool.shutdown()
  }

  fixture.test("an answer that arrives after the lock expired does not book the driver") { f =>
    val driver = f.newDriver(near)
    val m = f.matcher((_, _) => { Thread.sleep(600); true }, acceptWindow = 300.millis)
    val MatchResult.NoDriver(rideId) = f.request(m): @unchecked
    assert(f.locations.isAvailable(driver), "the driver goes back to the pool for the next ride")
    assertEquals(TestEnv.driverStatus(driver), "available")
    assertEquals(TestEnv.rides.find(rideId).map(r => (r.status, r.driverId)), Some((RideStatus.Cancelled, None)))
  }

  fixture.test("a failure mid-match cancels the ride instead of leaving it stuck") { f =>
    val driver = f.newDriver(near)
    val before = TestEnv.sql { c =>
      val rs = c.createStatement().executeQuery("SELECT COALESCE(MAX(id), 0) FROM rides")
      rs.next(); rs.getLong(1)
    }
    val m = f.matcher((_, _) => throw IllegalStateException("push service down"))
    intercept[IllegalStateException](f.request(m))

    val rideId = TestEnv.sql { c =>
      val ps = c.prepareStatement("SELECT id FROM rides WHERE id > ? AND rider_id = 1 ORDER BY id DESC LIMIT 1")
      ps.setLong(1, before)
      val rs = ps.executeQuery(); rs.next(); rs.getLong(1)
    }
    f.trackRide(rideId)
    assertEquals(TestEnv.rides.find(rideId).map(_.status), Some(RideStatus.Cancelled))
    assert(f.locations.isAvailable(driver))
    assertEquals(f.locks.owner(driver), None, "the lock is released on failure")
  }
