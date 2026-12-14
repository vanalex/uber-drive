package uberdrive

import uberdrive.domain.{GeoPoint, RideStatus}

import scala.concurrent.duration.*

/** Postgres as the source of truth: conditional transitions, the one-active-ride index, and the
  * reconciler that repairs Redis and stuck rides.
  */
class RideRepositorySuite extends munit.FunSuite:

  val fixture = FunFixture[RideFixture](_ => RideFixture(), _.cleanup())

  val here = GeoPoint(-122.4190, 37.7750)

  fixture.test("Postgres allows only one active ride per driver") { f =>
    val driver = f.newDriver(here)
    val first = f.newRide()
    val second = f.newRide()
    assert(TestEnv.rides.assign(first, driver))
    assert(!TestEnv.rides.assign(second, driver), "the unique index must refuse a second active ride")
    assertEquals(TestEnv.rides.find(second).map(_.status), Some(RideStatus.Matching))
  }

  fixture.test("accept only applies to the driver the ride was offered to") { f =>
    val offered = f.newDriver(here)
    val other = f.newDriver(here)
    val ride = f.newRide()
    assert(TestEnv.rides.assign(ride, offered))
    assert(!TestEnv.rides.accept(ride, other), "a different driver can't accept")
    assert(TestEnv.rides.unassign(ride, offered))
    assert(!TestEnv.rides.accept(ride, offered), "an offer that was withdrawn can't be accepted")
    assertEquals(TestEnv.driverStatus(offered), "available")
  }

  fixture.test("a full trip ends with the driver free in Postgres and Redis") { f =>
    val driver = f.newDriver(here)
    val ride = f.acceptedRide(driver)
    f.locations.markUnavailable(driver)

    for step <- List(RideStatus.EnRoute, RideStatus.Arrived, RideStatus.InProgress) do
      assert(f.lifecycle.advance(ride, step).isRight, s"-> ${step.db}")
      assertEquals(TestEnv.driverStatus(driver), "busy")

    val done = f.lifecycle.advance(ride, RideStatus.Completed)
    assertEquals(done.map(_.releasedDriver), Right(Some(driver)))
    assertEquals(TestEnv.driverStatus(driver), "available")
    assert(f.locations.isAvailable(driver))
  }

  fixture.test("moves outside the state machine are refused") { f =>
    val driver = f.newDriver(here)
    val ride = f.acceptedRide(driver)
    assert(f.lifecycle.advance(ride, RideStatus.Completed).isLeft, "accepted -> completed skips the trip")
    List(RideStatus.EnRoute, RideStatus.Arrived, RideStatus.InProgress).foreach(s => f.lifecycle.advance(ride, s))
    assert(f.lifecycle.advance(ride, RideStatus.Cancelled).isLeft, "can't cancel mid-trip")
    assert(f.lifecycle.advance(ride, RideStatus.Completed).isRight)
    assert(f.lifecycle.advance(ride, RideStatus.Cancelled).isLeft, "completed is final")
    assert(f.lifecycle.advance(f.newRide(), RideStatus.Accepted).isLeft, "acceptance goes through accept()")
  }

  fixture.test("cancelling an accepted ride frees its driver") { f =>
    val driver = f.newDriver(here)
    val ride = f.acceptedRide(driver)
    assertEquals(f.lifecycle.advance(ride, RideStatus.Cancelled).map(_.releasedDriver), Right(Some(driver)))
    assertEquals(TestEnv.driverStatus(driver), "available")
  }

  fixture.test("the reconciler cancels stuck offers and rebuilds availability from Postgres") { f =>
    val stuckDriver = f.newDriver(here)
    val busyDriver = f.newDriver(here)
    val freeDriver = f.newDriver(here)
    val offline = f.newDriver(here, available = false)
    f.acceptedRide(busyDriver)
    val stuck = f.newRide()
    assert(TestEnv.rides.assign(stuck, stuckDriver))
    TestEnv.update("UPDATE rides SET assigned_at = NOW() - INTERVAL '1 hour' WHERE id = ?", stuck)
    f.locations.markAvailable(offline) // Redis is wrong about this one

    val cancelled = f.reconciler.run(stuckAfter = 1.minute)

    assert(cancelled.contains(stuck), s"stuck offer should be cancelled, got $cancelled")
    assertEquals(TestEnv.rides.find(stuck).map(_.status), Some(RideStatus.Cancelled))
    assert(f.locations.isAvailable(stuckDriver), "freed by cancelling the stuck offer")
    assert(f.locations.isAvailable(freeDriver))
    assert(!f.locations.isAvailable(busyDriver), "on a trip")
    assert(!f.locations.isAvailable(offline), "offline in Postgres")
  }
