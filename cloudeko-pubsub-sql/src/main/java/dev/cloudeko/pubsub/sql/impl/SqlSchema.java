package dev.cloudeko.pubsub.sql.impl;

import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import io.vertx.sqlclient.Pool;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.function.Predicate;

/**
 * The tables of the brokers in one database, which it creates and upgrades as a backend opens. The table
 * {@code cloudeko_pubsub_schema} has a row for each migration that the database has. Each missing migration runs in a
 * transaction of its own, which first inserts its row: when another service applies the same migration at the same
 * time, its insert fails as a duplicate key, and the migration is left to it.
 *
 * <p>
 * A migration is the file {@code <VERSION>/<DIALECT>/V<VERSION>.sql} of {@code dev/cloudeko/pubsub/sql/migrations},
 * whose statements a blank line separates. MariaDB commits each {@code CREATE} by itself, so a migration that fails
 * there halfway leaves the tables it created.
 *
 * @param pool the pool of the database
 * @param dialect the name of the folder of the files of the database, such as {@code postgresql}
 * @param createTableStatement the statement that creates {@code cloudeko_pubsub_schema} when it is missing
 * @param isDuplicateKey whether a failure is the insert of a row whose key exists
 */
public record SqlSchema(Pool pool, String dialect, String createTableStatement, Predicate<Throwable> isDuplicateKey) {

  /**
   * The versions of the migrations, oldest first.
   */
  static final List<String> VERSIONS = List.of("20261218133922");

  /**
   * Applies the migrations that the database is missing, oldest first.
   *
   * @return done once the database has every migration
   */
  public Future<Void> migrate() {
    Future<Void> schema = pool.query(createTableStatement).execute().mapEmpty();
    for (String version : VERSIONS) {
      schema = schema.compose(_ -> migrate(version));
    }
    return schema;
  }

  private Future<Void> migrate(String version) {
    List<String> statements = readStatements(version);
    return pool.<Void> withTransaction(connection -> {
      Future<Void> migration = connection.query("INSERT INTO cloudeko_pubsub_schema (version, apply_time) VALUES ('"
          + version + "', " + Instant.now().toEpochMilli() + ")").execute().mapEmpty();
      for (String statement : statements) {
        migration = migration.compose(_ -> connection.query(statement).execute().mapEmpty());
      }
      return migration;
    }).recover(failure -> isDuplicateKey.test(failure) ? Future.succeededFuture() : Future.failedFuture(failure));
  }

  private List<String> readStatements(String version) {
    String path = "/dev/cloudeko/pubsub/sql/migrations/" + version + "/" + dialect + "/V" + version + ".sql";
    try (InputStream input = SqlSchema.class.getResourceAsStream(path)) {
      if (input == null) {
        throw new IllegalStateException("Migration '" + path + "' is missing from the module.");
      }
      return Arrays.stream(Buffer.buffer(input.readAllBytes()).toString().split(";\\s*\\n\\s*\\n"))
          .map(statement -> statement.strip().replaceFirst(";$", ""))
          .filter(statement -> !statement.isEmpty())
          .toList();
    } catch (IOException failure) {
      throw new UncheckedIOException("Migration '" + path + "' cannot be read.", failure);
    }
  }
}
