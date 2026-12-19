package dev.cloudeko.pubsub.sql;

import dev.cloudeko.data.Database;
import dev.cloudeko.data.protobuf.ProtobufExtension;
import dev.cloudeko.pubsub.driver.Backend;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.driver.Driver;
import dev.cloudeko.pubsub.sql.impl.ServerDatabase;
import dev.cloudeko.pubsub.sql.impl.SqlBackend;
import dev.cloudeko.pubsub.sql.impl.SqlSchema;
import dev.cloudeko.pubsub.sql.impl.SqliteDatabase;
import dev.cloudeko.pubsub.sql.internal.SqlDatabase;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import io.vertx.sqlclient.Pool;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.stream.Collectors;

/**
 * Keeps brokers in SQL databases, for {@code Connect} with the field {@code sql}. A backend is one pool: at most 8
 * connections to a database server, or one to a SQLite file. A broker's data are rows of {@code pubsub_subscriptions},
 * {@code pubsub_events} and {@code pubsub_deliveries}, which the driver creates and upgrades as the backend opens.
 *
 * <p>
 * The URL's scheme picks the database:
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
 * Another scheme fails {@link #normalize} with {@code INVALID_ARGUMENT}, naming it and these four. A server's URL has
 * no user, password, query or fragment, and needs {@code sql.username}. A SQLite file takes no user or password.
 */
public final class SqlDriver implements Driver {

  private static final System.Logger LOGGER = System.getLogger(SqlDriver.class.getName());

  private final List<SqlDatabase> databases = List.of(ServerDatabase.POSTGRESQL, ServerDatabase.MARIADB,
      ServerDatabase.SQLSERVER, new SqliteDatabase());

  @Override
  public String getName() {
    return "sql";
  }

  @Override
  public BackendSpecification normalize(BackendSpecification specification, Path dataDirectory) {
    BackendSpecification.Sql sql = (BackendSpecification.Sql) specification;
    return findDatabase(sql).normalize(sql, dataDirectory);
  }

  @Override
  public Future<Backend> connect(Vertx vertx, BackendSpecification specification) {
    BackendSpecification.Sql sql = (BackendSpecification.Sql) specification;
    SqlDatabase database = findDatabase(sql);
    Pool pool = database.createPool(vertx, sql);
    dev.cloudeko.data.Driver driver = database.createDataDriver();
    SqlSchema schema = new SqlSchema(pool, database.getDialect(), database.getSchemaTableStatement(),
        driver::duplicateKey);
    Database data = Database.builder(pool, driver).extension(new ProtobufExtension()).build();
    return schema.migrate()
        .<Backend> map(_ -> new SqlBackend(pool, data))
        .onFailure(failure -> LOGGER.log(System.Logger.Level.WARNING, () -> "Database '" + sql.url()
            + "' cannot be used.", failure))
        .recover(failure -> pool.close().transform(_ -> Future.failedFuture(database.isCredentialsRefused(failure)
            ? new StatusException(GrpcStatus.PERMISSION_DENIED, "Database '" + sql.url() + "' refused the"
                + " credentials of user '" + sql.username() + "'.")
            : new StatusException(GrpcStatus.UNAVAILABLE, "Database '" + sql.url() + "' cannot be used."))));
  }

  private SqlDatabase findDatabase(BackendSpecification.Sql specification) {
    String url = specification.url();
    String scheme = url.substring(0, Math.max(url.indexOf(':'), 0)).toLowerCase(Locale.ROOT);
    return databases.stream().filter(database -> database.getScheme().equals(scheme)).findFirst()
        .orElseThrow(() -> new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' has the scheme '"
            + scheme + "', which is not one of " + databases.stream().map(database -> "'" + database.getScheme()
                + "'").collect(Collectors.joining(", "))
            + "."));
  }
}
