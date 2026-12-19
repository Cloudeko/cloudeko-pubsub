package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.util.regex.Pattern;

abstract class PubSubHandler<Request, Response> implements Handler<GrpcServerRequest<Request, Response>> {

  protected static final Duration MAXIMUM_ACKNOWLEDGE_DEADLINE = Duration.ofSeconds(600);

  private static final System.Logger LOGGER = System.getLogger(PubSubHandler.class.getName());
  private static final Pattern NAME = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._/-]{0,254}");

  protected Connection getConnection() {
    return (Connection) UserLocal.KEY.get(Vertx.currentContext());
  }

  protected void checkName(String field, String name) {
    if (name.isEmpty()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field '" + field + "' must not be empty.");
    }
    if (!NAME.matcher(name).matches()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field '" + field + "' must be 1 to 255 letters, digits,"
          + " '.', '_', '-' and '/', starting with a letter or a digit, not '" + name + "'.");
    }
  }

  protected Duration checkDuration(String field, com.google.protobuf.Duration duration, Duration minimum,
      Duration maximum) {
    Duration length = Duration.ofSeconds(duration.getSeconds(), duration.getNanos());
    if (length.compareTo(minimum) < 0 || length.compareTo(maximum) > 0) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field '" + field + "' must be " + minimum.toMillis()
          + " ms to " + maximum.toMillis() + " ms, not " + length.toMillis() + " ms.");
    }
    return length;
  }

  protected void fail(GrpcServerResponse<?, ?> response, Throwable failure) {
    if (failure instanceof StatusException) {
      response.fail(failure);
      return;
    }
    LOGGER.log(System.Logger.Level.ERROR, "The backend failed.", failure);
    response.fail(new StatusException(GrpcStatus.INTERNAL, "The backend failed."));
  }
}
