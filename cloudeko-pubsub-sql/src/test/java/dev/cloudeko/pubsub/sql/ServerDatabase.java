package dev.cloudeko.pubsub.sql;

import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnectOptions;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

record ServerDatabase(String url, String username, String password) {

  private static final Duration TIMEOUT = Duration.ofSeconds(30);

  void empty(Vertx vertx) throws TimeoutException {
    Pool pool = Pool.pool(vertx, SqlConnectOptions.fromUri(url).setUser(username).setPassword(password),
        new PoolOptions().setMaxSize(1));
    try {
      pool.query("DROP TABLE IF EXISTS pubsub_deliveries, pubsub_events, pubsub_subscriptions, cloudeko_pubsub_schema")
          .execute().await(TIMEOUT);
    } finally {
      pool.close().await(TIMEOUT);
    }
  }
}
