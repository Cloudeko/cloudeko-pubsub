package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.VertxGen;

/**
 * Where a broker keeps its events.
 */
@VertxGen
public enum BrokerDriver {

  /**
   * The service's memory: fast, and gone when the service stops.
   */
  MEMORY,

  /**
   * A SQL database: PostgreSQL, MariaDB, SQL Server or a SQLite file. An event lasts until each of its subscriptions
   * has it.
   */
  SQL
}
