package dev.cloudeko.pubsub.sql.internal;

import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.sql.impl.ServerDatabase;
import dev.cloudeko.pubsub.sql.impl.SqliteDatabase;
import io.vertx.core.Vertx;
import io.vertx.sqlclient.Pool;
import java.nio.file.Path;

public sealed interface SqlDatabase permits ServerDatabase, SqliteDatabase {

  String getScheme();

  String getDialect();

  String getSchemaTableStatement();

  dev.cloudeko.data.Driver createDataDriver();

  BackendSpecification.Sql normalize(BackendSpecification.Sql specification, Path dataDirectory);

  Pool createPool(Vertx vertx, BackendSpecification.Sql specification);

  boolean isCredentialsRefused(Throwable failure);
}
