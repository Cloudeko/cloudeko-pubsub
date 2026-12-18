package dev.cloudeko.pubsub.api;

import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.net.URI;
import java.net.URISyntaxException;

/**
 * The field {@code sql} of a {@code Connect}. An error never shows the URL, which could hold a password.
 *
 * @param sql the field
 */
public record SqlDriverField(SqlDriver sql) {

  /**
   * Returns the specification of the field. An empty username or password is a missing one.
   *
   * @return the specification
   * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the URL is empty, is not a URL, or holds
   * a user or a password
   */
  public BackendSpecification toSpecification() {
    if (sql.getUrl().isEmpty()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must not be empty.");
    }
    URI url;
    try {
      url = new URI(sql.getUrl());
    } catch (URISyntaxException failure) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must be a URL, such as"
          + " 'postgresql://db:5432/events' or 'sqlite:events.db'.");
    }
    if (url.getScheme() == null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must start with a scheme, such as"
          + " 'postgresql:' or 'sqlite:'.");
    }
    if (url.getRawUserInfo() != null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'sql.url' must not hold a user or a password:"
          + " set fields 'sql.username' and 'sql.password'.");
    }
    return new BackendSpecification.Sql(sql.getUrl(), sql.getUsername().isEmpty() ? null : sql.getUsername(), sql
        .getPassword().isEmpty() ? null : sql.getPassword());
  }
}
