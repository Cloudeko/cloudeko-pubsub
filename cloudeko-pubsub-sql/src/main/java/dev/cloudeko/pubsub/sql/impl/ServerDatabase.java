package dev.cloudeko.pubsub.sql.impl;

import dev.cloudeko.data.mariadb.MariaDbDriver;
import dev.cloudeko.data.postgres.PostgresDriver;
import dev.cloudeko.data.sqlserver.SqlServerDriver;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.sql.internal.SqlDatabase;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import io.vertx.sqlclient.DatabaseException;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnectOptions;
import java.net.URI;
import java.nio.file.Path;
import java.util.Locale;
import java.util.Set;
import java.util.function.Supplier;

/**
 * A database server that the SQL client opens from its URL, with a pool of 8 connections. MariaDB connects with
 * {@code useAffectedRows=true}, so an update counts the rows it changes.
 */
public enum ServerDatabase implements SqlDatabase {

  POSTGRESQL("postgresql", 5432, null, PostgresDriver::new,
      "CREATE TABLE IF NOT EXISTS cloudeko_pubsub_schema (version VARCHAR(14) NOT NULL PRIMARY KEY,"
          + " apply_time BIGINT NOT NULL)",
      Set.of("28000", "28P01"), Set.of()),

  MARIADB("mariadb", 3306, "useAffectedRows=true", MariaDbDriver::new,
      "CREATE TABLE IF NOT EXISTS cloudeko_pubsub_schema (version VARCHAR(14) NOT NULL PRIMARY KEY,"
          + " apply_time BIGINT NOT NULL)",
      Set.of(), Set.of(1045)),

  SQLSERVER("sqlserver", 1433, null, SqlServerDriver::new,
      "IF OBJECT_ID(N'cloudeko_pubsub_schema', N'U') IS NULL CREATE TABLE cloudeko_pubsub_schema (version"
          + " VARCHAR(14) NOT NULL PRIMARY KEY, apply_time BIGINT NOT NULL)",
      Set.of(), Set.of(18456));

  private static final int MAXIMUM_POOL_SIZE = 8;

  private final String scheme;
  private final int defaultPort;
  private final String urlAttributes;
  private final Supplier<dev.cloudeko.data.Driver> dataDriver;
  private final String schemaTableStatement;
  private final Set<String> credentialSqlStates;
  private final Set<Integer> credentialErrorCodes;

  ServerDatabase(String scheme, int defaultPort, String urlAttributes, Supplier<dev.cloudeko.data.Driver> dataDriver,
      String schemaTableStatement, Set<String> credentialSqlStates, Set<Integer> credentialErrorCodes) {
    this.scheme = scheme;
    this.defaultPort = defaultPort;
    this.urlAttributes = urlAttributes;
    this.dataDriver = dataDriver;
    this.schemaTableStatement = schemaTableStatement;
    this.credentialSqlStates = credentialSqlStates;
    this.credentialErrorCodes = credentialErrorCodes;
  }

  @Override
  public String getScheme() {
    return scheme;
  }

  @Override
  public String getDialect() {
    return name().toLowerCase(Locale.ROOT);
  }

  @Override
  public String getSchemaTableStatement() {
    return schemaTableStatement;
  }

  @Override
  public dev.cloudeko.data.Driver createDataDriver() {
    return dataDriver.get();
  }

  @Override
  public BackendSpecification.Sql normalize(BackendSpecification.Sql specification, Path dataDirectory) {
    String example = "'" + scheme + "://db:" + defaultPort + "/events'";
    URI url = URI.create(specification.url());
    if (url.isOpaque() || url.getHost() == null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must name a host, such as " + example
          + ".");
    }
    if (url.getRawQuery() != null || url.getRawFragment() != null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must not have a query or a"
          + " fragment.");
    }
    String path = url.getPath().startsWith("/") ? url.getPath().substring(1) : url.getPath();
    if (path.isEmpty() || path.contains("/")) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must name one database as its path,"
          + " such as " + example + ".");
    }
    if (specification.username() == null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.username' must be set for a '" + scheme
          + "' URL.");
    }
    int port = url.getPort() < 0 ? defaultPort : url.getPort();
    return new BackendSpecification.Sql(scheme + "://" + url.getHost().toLowerCase(Locale.ROOT) + ":" + port + "/"
        + path, specification.username(), specification.password());
  }

  @Override
  public Pool createPool(Vertx vertx, BackendSpecification.Sql specification) {
    String url = urlAttributes == null ? specification.url() : specification.url() + "?" + urlAttributes;
    SqlConnectOptions connectOptions = SqlConnectOptions.fromUri(url).setUser(specification.username());
    if (specification.password() != null) {
      connectOptions.setPassword(specification.password());
    }
    return Pool.pool(vertx, connectOptions, new PoolOptions().setMaxSize(MAXIMUM_POOL_SIZE));
  }

  @Override
  public boolean isCredentialsRefused(Throwable failure) {
    return failure instanceof DatabaseException database && (credentialSqlStates.contains(database.getSqlState())
        || credentialErrorCodes.contains(database.getErrorCode()));
  }
}
