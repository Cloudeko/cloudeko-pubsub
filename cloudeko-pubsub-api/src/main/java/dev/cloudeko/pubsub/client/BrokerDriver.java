package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.VertxGen;

/**
 * Where the events of a broker live.
 */
@VertxGen
public enum BrokerDriver {

  /**
   * The memory of the service: fast, and gone when the service stops.
   */
  MEMORY,

  /**
   * A SQL database: PostgreSQL, MariaDB, SQL Server or a SQLite file. Every event lasts until each of its
   * subscriptions has it.
   */
  SQL
}
