package uberdrive

import uberdrive.lock.DriverLock

import java.util.concurrent.{CountDownLatch, Executors}
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future}

class DriverLockSuite extends munit.FunSuite:

  val fixture = FunFixture[(String, DriverLock)](
    setup = _ =>
      TestEnv.requireRedis()
      val prefix = TestEnv.freshPrefix()
      (prefix, DriverLock(TestEnv.redis, s"$prefix:lock:driver"))
    ,
    teardown = (prefix, _) => TestEnv.dropKeys(prefix)
  )

  fixture.test("only the first ride gets the driver while the lock is held") { (_, locks) =>
    val first = locks.acquire(5, rideId = 100, ttl = 10.seconds)
    val second = locks.acquire(5, rideId = 200, ttl = 10.seconds)
    assert(first.isDefined)
    assertEquals(second, None)
    assert(locks.isHeldBy(5, first.get))
    val left = locks.remainingMillis(5)
    assert(left > 0 && left <= 10_000, s"TTL should be the accept window, was $left ms")
  }

  fixture.test("the lock expires by itself, and a late release can't remove the next holder's lock") { (_, locks) =>
    val stale = locks.acquire(7, rideId = 300, ttl = 300.millis).get
    Thread.sleep(500)
    assertEquals(locks.owner(7), None)

    val fresh = locks.acquire(7, rideId = 400, ttl = 10.seconds).get
    assert(!locks.release(7, stale), "an expired holder must not delete someone else's lock")
    assert(locks.isHeldBy(7, fresh))

    assert(locks.release(7, fresh))
    assertEquals(locks.owner(7), None)
  }

  fixture.test("20 concurrent claims on one driver produce exactly one winner") { (_, locks) =>
    val pool = Executors.newFixedThreadPool(20)
    given ExecutionContext = ExecutionContext.fromExecutor(pool)
    val start = CountDownLatch(1)
    try
      val attempts = (1 to 20).map { ride =>
        Future { start.await(); locks.acquire(1, ride.toLong, 10.seconds) }
      }
      start.countDown()
      val winners = Await.result(Future.sequence(attempts), 10.seconds).flatten
      assertEquals(winners.size, 1)
    finally pool.shutdown()
  }
