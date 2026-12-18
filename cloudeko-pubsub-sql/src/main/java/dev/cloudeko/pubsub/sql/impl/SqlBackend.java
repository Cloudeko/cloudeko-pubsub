package dev.cloudeko.pubsub.sql.impl;

import dev.cloudeko.data.Database;
import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.Broker;
import io.vertx.core.Future;
import io.vertx.sqlclient.Pool;
import java.util.HashMap;
import java.util.Map;

/**
 * A SQL database, through one pool, and its brokers by name.
 */
public final class SqlBackend implements Backend {

  private final Pool pool;
  private final Database database;
  private final Map<String, SqlBroker> brokerByName = new HashMap<>();

  public SqlBackend(Pool pool, Database database) {
    this.pool = pool;
    this.database = database;
  }

  @Override
  public Broker broker(String name) {
    return brokerByName.computeIfAbsent(name, _ -> new SqlBroker(name, database));
  }

  @Override
  public Future<Void> close() {
    return pool.close();
  }
}
