package uberdrive

import uberdrive.domain.{DriverKey, GeoPoint}
import uberdrive.location.DriverLocationStore

class DriverLocationStoreSuite extends munit.FunSuite:

  val fixture = FunFixture[(String, DriverLocationStore)](
    setup = _ =>
      TestEnv.requireRedis()
      val prefix = TestEnv.freshPrefix()
      (prefix, DriverLocationStore(TestEnv.redis, s"$prefix:drivers"))
    ,
    teardown = (prefix, _) => TestEnv.dropKeys(prefix)
  )

  val downtown = GeoPoint(-122.4194, 37.7749)

  fixture.test("a new ping overwrites the driver's previous position") { (_, store) =>
    store.updateLocation(1, downtown)
    store.updateLocation(1, GeoPoint(-122.4089, 37.7837))
    assertEquals(TestEnv.redis.zcard(store.locationsKey), 1L)
    val pos = store.position(1).get
    assertEqualsDouble(pos.lng, -122.4089, 1e-4)
    assertEqualsDouble(pos.lat, 37.7837, 1e-4)
  }

  fixture.test("last-seen time comes from Redis's clock") { (_, store) =>
    store.updateLocation(1, downtown)
    val redisNow = TestEnv.redisNow()
    assertEqualsDouble(store.lastSeen(1).get, redisNow, 2.0)
  }

  fixture.test("nearby search returns only available drivers in radius, nearest first") { (_, store) =>
    store.updateLocation(1, GeoPoint(-122.4089, 37.7837)) // ~1.3 km
    store.updateLocation(2, GeoPoint(-122.4180, 37.7755)) // ~0.1 km, busy
    store.updateLocation(3, GeoPoint(-122.4378, 37.7594)) // ~2.4 km
    store.updateLocation(4, GeoPoint(-122.3790, 37.6213)) // SFO, ~17 km
    Seq(1, 3, 4).foreach(store.markAvailable)

    val found = store.nearbyAvailable(downtown, radiusKm = 5, limit = 10)
    assertEquals(found.map(_.driverId), List(1, 3))
    assert(found.head.distanceKm < found(1).distanceKm)
  }

  fixture.test("busy drivers next to the pickup don't hide free ones further out") { (_, store) =>
    (1 to 3).foreach(id => store.updateLocation(id, GeoPoint(-122.4194 + id * 1e-4, 37.7749)))
    store.updateLocation(9, GeoPoint(-122.4378, 37.7594))
    store.markAvailable(9)
    assertEquals(store.nearbyAvailable(downtown, radiusKm = 5, limit = 1).map(_.driverId), List(9))
  }

  fixture.test("the sweep removes late drivers and drivers that never checked in") { (_, store) =>
    (1 to 10).foreach(store.markAvailable)
    (1 to 8).foreach(id => store.updateLocation(id, downtown))
    // 6-8 last reported a minute ago
    val minuteAgo = TestEnv.redisNow() - 60
    (6 to 8).foreach(id => TestEnv.redis.zadd(store.lastSeenKey, minuteAgo, DriverKey(id)))
    // 9-10 got into the geo set without a timestamp (backfill/bug)
    (9 to 10).foreach(id => TestEnv.redis.geoadd(store.locationsKey, downtown.lng, downtown.lat, DriverKey(id)))

    assertEquals(store.cleanupStale(thresholdSeconds = 30), (6 to 10).toList)
    assertEquals(store.nearbyAvailable(downtown, 5, 20).map(_.driverId).sorted, (1 to 5).toList)
    assertEquals(TestEnv.redis.zcard(store.locationsKey), 5L)
    assertEquals(TestEnv.redis.zcard(store.lastSeenKey), 5L)
    assertEquals(TestEnv.redis.scard(store.availableKey), 5L)
  }

  fixture.test("replacing the available set swaps it in full") { (_, store) =>
    Seq(1, 2, 3).foreach(store.markAvailable)
    store.replaceAvailable(Set(3, 4))
    assertEquals((1 to 4).filter(store.isAvailable).toList, List(3, 4))
    store.replaceAvailable(Set.empty)
    assertEquals(TestEnv.redis.scard(store.availableKey), 0L)
  }
