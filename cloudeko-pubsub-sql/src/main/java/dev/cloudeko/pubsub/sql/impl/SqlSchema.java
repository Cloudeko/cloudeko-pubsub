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
 * Creates and upgrades the brokers' tables as a backend opens. Each missing migration runs in its own transaction,
 * which first inserts its row into {@code cloudeko_pubsub_schema}, so a second service that runs it at the same time
 * fails on the duplicate key and leaves it. Its statements are in
 * {@code dev/cloudeko/pubsub/sql/migrations/<VERSION>/<DIALECT>/V<VERSION>.sql}, separated by a blank line. MariaDB
 * commits each {@code CREATE} on its own, so a migration that fails there halfway keeps the tables it created.
 */
public record SqlSchema(Pool pool, String dialect, String createTableStatement, Predicate<Throwable> isDuplicateKey) {

  static final List<String> VERSIONS = List.of("20261218133922");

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
