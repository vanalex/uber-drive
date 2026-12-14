package uberdrive

import redis.clients.jedis.JedisPooled
import uberdrive.config.Config
import uberdrive.db.Migrations
import uberdrive.ride.RideRepository

import java.sql.Connection
import java.util.{Properties, UUID}
import scala.jdk.CollectionConverters.*
import scala.util.{Try, Using}

/** Shared connections for the integration suites. Start the stack with `docker compose up -d`. */
object TestEnv:
  val cfg: Config = Config.fromEnv()
  lazy val redis: JedisPooled = new JedisPooled(cfg.redisHost, cfg.redisPort)
  lazy val rides: RideRepository = RideRepository(cfg.pgUrl, cfg.pgUser, cfg.pgPassword)

  val NotRunning = "Redis/Postgres not reachable: run `docker compose up -d` first"

  /** Fail (not skip) when a service is down: a skipped integration test looks like a pass. */
  def requireRedis(): Unit =
    Try(redis.ping()).failed.foreach(e => throw AssertionError(s"$NotRunning ($e)"))

  def requirePostgres(): Unit =
    Try(rides.ping()).failed.foreach(e => throw AssertionError(s"$NotRunning ($e)"))
    migrated: Unit

  private lazy val migrated: Int = Migrations.run(cfg)

  /** A key prefix no other test uses, so tests never see each other's (or the demo's) keys. */
  def freshPrefix(): String = s"test:${UUID.randomUUID().toString.take(8)}"

  /** Redis server time in epoch seconds. */
  def redisNow(): Double =
    val t = redis.eval("return redis.call('TIME')").asInstanceOf[java.util.List[String]]
    t.get(0).toDouble + t.get(1).toDouble / 1e6

  /** Delete every key under `prefix`. */
  def dropKeys(prefix: String): Unit =
    redis.keys(s"$prefix:*").asScala.foreach(redis.del)

  /** Raw SQL for test setup and teardown. */
  def sql[A](f: Connection => A): A =
    val props = Properties()
    props.setProperty("user", cfg.pgUser)
    props.setProperty("password", cfg.pgPassword)
    Using.resource(new org.postgresql.Driver().connect(cfg.pgUrl, props))(f)

  def update(statement: String, params: Any*): Int =
    sql { c =>
      Using.resource(c.prepareStatement(statement)) { ps =>
        params.zipWithIndex.foreach((p, i) => ps.setObject(i + 1, p))
        ps.executeUpdate()
      }
    }

  /** Insert a driver only this test knows about, so tests don't depend on seeded or demo rows. */
  def insertDriver(status: String = "available"): Int =
    sql { c =>
      Using.resource(c.prepareStatement(
        "INSERT INTO drivers (name, email, status) VALUES (?, ?, ?) RETURNING id"
      )) { ps =>
        val tag = UUID.randomUUID().toString.take(8)
        ps.setString(1, s"Test $tag"); ps.setString(2, s"$tag@test.invalid"); ps.setString(3, status)
        Using.resource(ps.executeQuery()) { rs => rs.next(); rs.getInt(1) }
      }
    }

  def driverStatus(driverId: Int): String =
    sql { c =>
      Using.resource(c.prepareStatement("SELECT status FROM drivers WHERE id = ?")) { ps =>
        ps.setInt(1, driverId)
        Using.resource(ps.executeQuery()) { rs => rs.next(); rs.getString(1) }
      }
    }
