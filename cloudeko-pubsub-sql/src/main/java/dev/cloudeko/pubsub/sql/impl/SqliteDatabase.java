package dev.cloudeko.pubsub.sql.impl;

import dev.cloudeko.data.sqlite.SqliteDriver;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.sql.internal.SqlDatabase;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import io.vertx.jdbcclient.JDBCConnectOptions;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import java.nio.file.Path;

public final class SqliteDatabase implements SqlDatabase {

  private static final String SCHEME = "sqlite";

  @Override
  public String getScheme() {
    return SCHEME;
  }

  @Override
  public String getDialect() {
    return SCHEME;
  }

  @Override
  public String getSchemaTableStatement() {
    return "CREATE TABLE IF NOT EXISTS cloudeko_pubsub_schema (version VARCHAR(14) NOT NULL PRIMARY KEY,"
        + " apply_time BIGINT NOT NULL)";
  }

  @Override
  public dev.cloudeko.data.Driver createDataDriver() {
    return new SqliteDriver();
  }

  @Override
  public BackendSpecification.Sql normalize(BackendSpecification.Sql specification, Path dataDirectory) {
    if (specification.username() != null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.username' must not be set for a '" + SCHEME
          + ":' URL.");
    }
    if (specification.password() != null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.password' must not be set for a '" + SCHEME
          + ":' URL.");
    }
    String path = specification.url().substring(SCHEME.length() + 1);
    if (path.isEmpty() || path.startsWith("//")) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must be the path of a file, such as '"
          + SCHEME + ":events.db'.");
    }
    return new BackendSpecification.Sql(SCHEME + ":" + dataDirectory.resolve(path).toAbsolutePath().normalize(), null,
        null);
  }

  @Override
  public Pool createPool(Vertx vertx, BackendSpecification.Sql specification) {
    return JDBCPool.pool(vertx, new JDBCConnectOptions().setJdbcUrl("jdbc:" + specification.url()),
        new PoolOptions().setMaxSize(1));
  }

  @Override
  public boolean isCredentialsRefused(Throwable failure) {
    return false;
  }
}
