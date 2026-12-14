package uberdrive.db

import org.flywaydb.core.Flyway
import uberdrive.config.Config

/** Applies src/main/resources/db/migration to the database.
  *
  * Version 1 is db/init.sql, which the Postgres container runs on first start. Flyway records it as
  * the baseline and applies V2 onwards, both on a fresh database and on one created before Flyway
  * was added.
  */
object Migrations:
  def run(cfg: Config): Int =
    Flyway
      .configure(getClass.getClassLoader)
      .dataSource(cfg.pgUrl, cfg.pgUser, cfg.pgPassword)
      .baselineOnMigrate(true)
      .baselineVersion("1")
      .baselineDescription("db/init.sql")
      .load()
      .migrate()
      .migrationsExecuted
