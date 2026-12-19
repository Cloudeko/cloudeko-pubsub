package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.SqlDriver;
import dev.cloudeko.pubsub.connection.internal.Connection;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;
import io.vertx.grpc.server.StatusException;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.util.regex.Pattern;

final class ConnectHandler extends PubSubHandler<ConnectRequest, dev.cloudeko.pubsub.api.v1.Connection> {

  private static final Pattern BROKER = Pattern.compile("[a-z][a-z0-9-]{0,62}");
  private static final Duration MINIMUM_IDLE_TIMEOUT = Duration.ofSeconds(10);
  private static final Duration MAXIMUM_IDLE_TIMEOUT = Duration.ofHours(24);
  private static final Duration DEFAULT_IDLE_TIMEOUT = Duration.ofMinutes(15);

  private final PubSubGrpcService service;

  ConnectHandler(PubSubGrpcService service) {
    this.service = service;
  }

  @Override
  public void handle(GrpcServerRequest<ConnectRequest, dev.cloudeko.pubsub.api.v1.Connection> request) {
    request.handler(connectRequest -> connect(connectRequest, request.response()));
  }

  private void connect(ConnectRequest request,
      GrpcServerResponse<ConnectRequest, dev.cloudeko.pubsub.api.v1.Connection> response) {
    BackendSpecification specification = switch (request.getDriverCase()) {
      case MEMORY -> new BackendSpecification.Memory();
      case SQL -> readSql(request.getSql());
      case DRIVER_NOT_SET -> throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'driver' must be set:"
          + " 'memory' or 'sql'.");
    };
    Duration idleTimeout = request.hasIdleTimeout()
        ? checkDuration("idle_timeout", request.getIdleTimeout(), MINIMUM_IDLE_TIMEOUT, MAXIMUM_IDLE_TIMEOUT)
        : DEFAULT_IDLE_TIMEOUT;
    if (!BROKER.matcher(request.getBroker()).matches()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'broker' must be 1 to 63 lower-case letters,"
          + " digits and '-', starting with a letter, not '" + request.getBroker() + "'.");
    }
    service.connect(specification, request.getBroker(), idleTimeout)
        .map(Connection::toProtobuf)
        .onSuccess(response::end)
        .onFailure(failure -> fail(response, failure));
  }

  private BackendSpecification readSql(SqlDriver sql) {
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
    return new BackendSpecification.Sql(sql.getUrl(), sql.getUsername().isEmpty() ? null : sql.getUsername(),
        sql.getPassword().isEmpty() ? null : sql.getPassword());
  }
}
