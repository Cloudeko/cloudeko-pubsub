package dev.cloudeko.pubsub.sql;

import dev.cloudeko.data.Database;
import dev.cloudeko.data.protobuf.ProtobufExtension;
import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.sql.impl.SqlBackend;
import dev.cloudeko.pubsub.sql.impl.SqlSchema;
import dev.cloudeko.pubsub.sql.internal.SqlDatabase;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import io.vertx.jdbcclient.JDBCConnectOptions;
import io.vertx.jdbcclient.JDBCPool;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PoolOptions;
import io.vertx.sqlclient.SqlConnectOptions;
import java.net.URI;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * The driver of SQL databases, for the field {@code sql} of a {@code Connect}. Its backend is one pool of the
 * database, and its brokers are rows of the tables {@code pubsub_subscriptions}, {@code pubsub_events} and
 * {@code pubsub_deliveries}, which it creates and upgrades as the backend opens.
 *
 * <p>
 * The scheme of the URL picks the database:
 * <table>
 * <caption>Schemes</caption>
 * <tr>
 * <th>Scheme</th>
 * <th>Database</th>
 * <th>URL</th>
 * </tr>
 * <tr>
 * <td>{@code postgresql}</td>
 * <td>PostgreSQL</td>
 * <td>{@code postgresql://db:5432/events}</td>
 * </tr>
 * <tr>
 * <td>{@code mariadb}</td>
 * <td>MariaDB</td>
 * <td>{@code mariadb://db:3306/events}</td>
 * </tr>
 * <tr>
 * <td>{@code sqlserver}</td>
 * <td>SQL Server</td>
 * <td>{@code sqlserver://db:1433/events}</td>
 * </tr>
 * <tr>
 * <td>{@code sqlite}</td>
 * <td>a SQLite file in the data folder</td>
 * <td>{@code sqlite:events.db}</td>
 * </tr>
 * </table>
 *
 * <p>
 * A URL of any other scheme fails {@link #normalize} with an {@link StatusException} {@code INVALID_ARGUMENT} that
 * names its scheme and these four.
 *
 * <p>
 * A backend of a server has one pool of at most 8 connections, and a SQLite file one connection.
 *
 * <p>
 * A database server takes a URL with no user, password, query or fragment, and a {@code Connect} that sets
 * {@code sql.username}. The driver writes the URL with the scheme and the host in lower case, and the port of the
 * database when it has none. A SQLite file takes no user or password, and its path is resolved against the data
 * folder.
 */
public final class SqlDriver implements Driver {

  private static final System.Logger LOGGER = System.getLogger(SqlDriver.class.getName());

  @Override
  public String getName() {
    return "sql";
  }

  @Override
  public BackendSpecification normalize(BackendSpecification specification, Path dataDirectory) {
    BackendSpecification.Sql sql = (BackendSpecification.Sql) specification;
    SqlDatabase database = findDatabase(sql);
    return database.isFile() ? normalizeFile(database, sql, dataDirectory) : normalizeServer(database, sql);
  }

  @Override
  public Future<Backend> connect(Vertx vertx, BackendSpecification specification) {
    BackendSpecification.Sql sql = (BackendSpecification.Sql) specification;
    SqlDatabase database = findDatabase(sql);
    Pool pool = createPool(vertx, database, sql);
    dev.cloudeko.data.Driver driver = database.dataDriver();
    SqlSchema schema = new SqlSchema(pool, database.dialect(), database.createSchemaTable(), driver::duplicateKey);
    Database data = Database.builder(pool, driver).extension(new ProtobufExtension()).build();
    return schema.migrate()
        .<Backend> map(_ -> new SqlBackend(pool, data))
        .recover(failure -> closeAfterFailure(pool, database, sql, failure));
  }

  private Future<Backend> closeAfterFailure(Pool pool, SqlDatabase database, BackendSpecification.Sql sql,
      Throwable failure) {
    LOGGER.log(System.Logger.Level.WARNING, () -> "Database '" + sql.url() + "' cannot be used.", failure);
    StatusException status = database.isCredentialsRefused(failure)
        ? new StatusException(GrpcStatus.PERMISSION_DENIED, "Database '" + sql.url() + "' refused the credentials"
            + " of user '" + sql.username() + "'.")
        : new StatusException(GrpcStatus.UNAVAILABLE, "Database '" + sql.url() + "' cannot be used.");
    return pool.close().transform(_ -> Future.failedFuture(status));
  }

  private SqlDatabase findDatabase(BackendSpecification.Sql specification) {
    String url = specification.url();
    String scheme = url.substring(0, Math.max(url.indexOf(':'), 0)).toLowerCase(Locale.ROOT);
    return Arrays.stream(SqlDatabase.values()).filter(database -> database.scheme().equals(scheme)).findFirst()
        .orElseThrow(() -> new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' has the scheme '"
            + scheme + "', which is not one of " + Arrays.stream(SqlDatabase.values()).map(database -> "'"
                + database.scheme() + "'").collect(Collectors.joining(", "))
            + "."));
  }

  private BackendSpecification.Sql normalizeServer(SqlDatabase database, BackendSpecification.Sql specification) {
    String scheme = database.scheme();
    String example = "'" + scheme + "://db:" + database.defaultPort() + "/events'";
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
    int port = url.getPort() < 0 ? database.defaultPort() : url.getPort();
    return new BackendSpecification.Sql(scheme + "://" + url.getHost().toLowerCase(Locale.ROOT) + ":" + port + "/"
        + path, specification.username(), specification.password());
  }

  private BackendSpecification.Sql normalizeFile(SqlDatabase database, BackendSpecification.Sql specification,
      Path dataDirectory) {
    String scheme = database.scheme();
    if (specification.username() != null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.username' must not be set for a '" + scheme
          + ":' URL.");
    }
    if (specification.password() != null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.password' must not be set for a '" + scheme
          + ":' URL.");
    }
    String path = specification.url().substring(scheme.length() + 1);
    if (path.isEmpty() || path.startsWith("//")) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must be the path of a file, such as '"
          + scheme + ":events.db'.");
    }
    return new BackendSpecification.Sql(scheme + ":" + dataDirectory.resolve(path).toAbsolutePath().normalize(), null,
        null);
  }

  private Pool createPool(Vertx vertx, SqlDatabase database, BackendSpecification.Sql specification) {
    PoolOptions options = new PoolOptions().setMaxSize(database.maximumPoolSize());
    if (database.isFile()) {
      return JDBCPool.pool(vertx, new JDBCConnectOptions().setJdbcUrl("jdbc:" + specification.url()), options);
    }
    SqlConnectOptions connectOptions = SqlConnectOptions.fromUri(database.connectionUrl(specification.url()))
        .setUser(specification.username());
    if (specification.password() != null) {
      connectOptions.setPassword(specification.password());
    }
    return Pool.pool(vertx, connectOptions, options);
  }
}
