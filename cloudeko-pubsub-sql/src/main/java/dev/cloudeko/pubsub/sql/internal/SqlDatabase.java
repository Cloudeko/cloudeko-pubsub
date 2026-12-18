package dev.cloudeko.pubsub.sql.internal;

import dev.cloudeko.data.mariadb.MariaDbDriver;
import dev.cloudeko.data.postgres.PostgresDriver;
import dev.cloudeko.data.sqlite.SqliteDriver;
import dev.cloudeko.data.sqlserver.SqlServerDriver;
import io.vertx.sqlclient.DatabaseException;
import java.util.Locale;
import java.util.Set;
import java.util.function.Supplier;

/**
 * The databases that the SQL driver opens, and what differs between them: the scheme of their URLs, their port when a
 * URL has none, the attributes their connection URL needs, whether they are a file, the size of their pool, the
 * statement that creates the table of the migrations, and the errors with which they refuse credentials. Every
 * database but SQLite is a server, which the universal SQL client opens from its URL. SQLite is a file in the data
 * folder, which the JDBC client opens with one connection, since a file takes one writer at a time.
 */
public enum SqlDatabase {

  /**
   * PostgreSQL, at {@code postgresql://}.
   */
  POSTGRESQL("postgresql", 5432, null, false, 8, PostgresDriver::new,
      "CREATE TABLE IF NOT EXISTS cloudeko_pubsub_schema (version VARCHAR(14) NOT NULL PRIMARY KEY,"
          + " apply_time BIGINT NOT NULL)",
      Set.of("28000", "28P01"), Set.of()),

  /**
   * MariaDB, at {@code mariadb://}. Its connections count the rows that a statement changes, not the rows it matches,
   * which the data access needs.
   */
  MARIADB("mariadb", 3306, "useAffectedRows=true", false, 8, MariaDbDriver::new,
      "CREATE TABLE IF NOT EXISTS cloudeko_pubsub_schema (version VARCHAR(14) NOT NULL PRIMARY KEY,"
          + " apply_time BIGINT NOT NULL)",
      Set.of(), Set.of(1045)),

  /**
   * SQL Server, at {@code sqlserver://}.
   */
  SQLSERVER("sqlserver", 1433, null, false, 8, SqlServerDriver::new,
      "IF OBJECT_ID(N'cloudeko_pubsub_schema', N'U') IS NULL CREATE TABLE cloudeko_pubsub_schema (version"
          + " VARCHAR(14) NOT NULL PRIMARY KEY, apply_time BIGINT NOT NULL)",
      Set.of(), Set.of(18456)),

  /**
   * SQLite, at {@code sqlite:<PATH>}, a file in the data folder.
   */
  SQLITE("sqlite", 0, null, true, 1, SqliteDriver::new,
      "CREATE TABLE IF NOT EXISTS cloudeko_pubsub_schema (version VARCHAR(14) NOT NULL PRIMARY KEY,"
          + " apply_time BIGINT NOT NULL)",
      Set.of(), Set.of());

  private final String scheme;
  private final int defaultPort;
  private final String urlAttributes;
  private final boolean isFile;
  private final int maximumPoolSize;
  private final Supplier<dev.cloudeko.data.Driver> dataDriver;
  private final String createSchemaTable;
  private final Set<String> credentialSqlStates;
  private final Set<Integer> credentialErrorCodes;

  SqlDatabase(String scheme, int defaultPort, String urlAttributes, boolean isFile, int maximumPoolSize,
      Supplier<dev.cloudeko.data.Driver> dataDriver, String createSchemaTable, Set<String> credentialSqlStates,
      Set<Integer> credentialErrorCodes) {
    this.scheme = scheme;
    this.defaultPort = defaultPort;
    this.urlAttributes = urlAttributes;
    this.isFile = isFile;
    this.maximumPoolSize = maximumPoolSize;
    this.dataDriver = dataDriver;
    this.createSchemaTable = createSchemaTable;
    this.credentialSqlStates = credentialSqlStates;
    this.credentialErrorCodes = credentialErrorCodes;
  }

  /**
   * @return the scheme of the URLs of the database, in lower case, such as {@code postgresql}
   */
  public String scheme() {
    return scheme;
  }

  /**
   * @return the port of a URL that names none, or {@code 0} for SQLite, whose URLs have no port
   */
  public int defaultPort() {
    return defaultPort;
  }

  /**
   * Returns the URL with which the client connects to a URL in its normal form: the URL with the attributes that the
   * database needs.
   *
   * @param url a URL in its normal form
   * @return the URL to connect to
   */
  public String connectionUrl(String url) {
    return urlAttributes == null ? url : url + "?" + urlAttributes;
  }

  /**
   * @return {@code true} when the database is a file in the data folder, whose URL is {@code <SCHEME>:<PATH>} and
   * whose {@code Connect} sets no username or password
   */
  public boolean isFile() {
    return isFile;
  }

  /**
   * @return the most connections of the pool of a backend
   */
  public int maximumPoolSize() {
    return maximumPoolSize;
  }

  /**
   * @return a new driver of the database for the data access
   */
  public dev.cloudeko.data.Driver dataDriver() {
    return dataDriver.get();
  }

  /**
   * @return the dialect of the migrations of the database, which names their folder, such as {@code postgresql}
   */
  public String dialect() {
    return name().toLowerCase(Locale.ROOT);
  }

  /**
   * @return the statement that creates the table {@code cloudeko_pubsub_schema}, with the columns {@code version}, the
   * primary key, and {@code apply_time}, when it is missing
   */
  public String createSchemaTable() {
    return createSchemaTable;
  }

  /**
   * @param failure a failure to open a backend of the database
   * @return {@code true} when the database refused the username or the password
   */
  public boolean isCredentialsRefused(Throwable failure) {
    return failure instanceof DatabaseException database && (credentialSqlStates.contains(database.getSqlState())
        || credentialErrorCodes.contains(database.getErrorCode()));
  }
}
