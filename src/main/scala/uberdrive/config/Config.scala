package uberdrive.config

/** Connection settings. Defaults match docker-compose.yml. */
final case class Config(
    redisHost: String,
    redisPort: Int,
    pgUrl: String,
    pgUser: String,
    pgPassword: String
)

object Config:
  def fromEnv(): Config = Config(
    redisHost = sys.env.getOrElse("REDIS_HOST", "localhost"),
    redisPort = sys.env.get("REDIS_PORT").map(_.toInt).getOrElse(6379),
    pgUrl = sys.env.getOrElse("PG_URL", "jdbc:postgresql://localhost:5432/uber_demo"),
    pgUser = sys.env.getOrElse("PG_USER", "demo"),
    pgPassword = sys.env.getOrElse("PG_PASSWORD", "demo")
  )
