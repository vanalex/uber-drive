package uberdrive.lock

import redis.clients.jedis.UnifiedJedis
import redis.clients.jedis.params.SetParams

import java.util.UUID
import scala.concurrent.duration.FiniteDuration
import scala.jdk.CollectionConverters.*

/** Proof of holding a driver lock. Releasing requires it, so a holder whose lock already expired
  * cannot delete the next holder's lock.
  */
opaque type LockToken = String
object LockToken:
  private[lock] def apply(value: String): LockToken = value
  extension (t: LockToken) def value: String = t

/** Deep dive 3, "Great" option: a per-driver lock in Redis with a TTL.
  *
  * `SET lock:driver:<id> <token> NX PX <ttl>` is atomic, so only one ride can hold a driver. The
  * TTL is the driver's acceptance window: if the matching service crashes or the driver never
  * answers, the lock expires by itself and no cleanup job is needed.
  *
  * Limitation: single Redis node. If the primary fails over before the key reaches a replica, two
  * holders can exist; a fencing token checked by the database on write closes that gap.
  */
final class DriverLock(redis: UnifiedJedis, prefix: String = "lock:driver"):

  def key(driverId: Int): String = s"$prefix:$driverId"

  /** Try to lock `driverId` for `rideId`. Returns the token if this caller won. */
  def acquire(driverId: Int, rideId: Long, ttl: FiniteDuration): Option[LockToken] =
    val token = s"ride:$rideId:${UUID.randomUUID().toString.take(8)}"
    val reply = redis.set(key(driverId), token, SetParams.setParams().nx().px(ttl.toMillis))
    Option.when(reply == "OK")(LockToken(token))

  /** Release only if `token` still owns the lock. Returns whether a key was deleted. */
  def release(driverId: Int, token: LockToken): Boolean =
    redis.eval(DriverLock.ReleaseScript, List(key(driverId)).asJava, List(token.value).asJava) == 1L

  def isHeldBy(driverId: Int, token: LockToken): Boolean = owner(driverId).contains(token.value)

  /** Current holder's token, if any. */
  def owner(driverId: Int): Option[String] = Option(redis.get(key(driverId)))

  /** Remaining time in milliseconds: -2 if no lock, -1 if the key has no TTL. */
  def remainingMillis(driverId: Int): Long = redis.pttl(key(driverId))

object DriverLock:
  private val ReleaseScript =
    """if redis.call('GET', KEYS[1]) == ARGV[1] then
      |  return redis.call('DEL', KEYS[1])
      |else
      |  return 0
      |end""".stripMargin
