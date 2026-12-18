package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;
import io.vertx.grpc.server.StatusException;

/**
 * The handler of a method of the service: the connection of the call, and the status of a failure.
 *
 * @param <Request> the request of the method
 * @param <Response> the response of the method
 */
abstract class PubSubHandler<Request, Response> implements Handler<GrpcServerRequest<Request, Response>> {

  private static final System.Logger LOGGER = System.getLogger(PubSubHandler.class.getName());

  /**
   * Returns the connection of the call, which the {@link AuthenticationHandler} put in the context of the request.
   *
   * @return the connection
   */
  protected Connection connection() {
    return (Connection) UserLocal.KEY.get(Vertx.currentContext());
  }

  /**
   * Ends a call that failed. A {@link StatusException} gives the status and the message of the call. Any other
   * failure gives {@code INTERNAL} and the message {@code The backend failed.}, and goes only to the log.
   *
   * @param response the response of the call
   * @param failure the failure
   */
  protected void fail(GrpcServerResponse<?, ?> response, Throwable failure) {
    if (failure instanceof StatusException) {
      response.fail(failure);
      return;
    }
    LOGGER.log(System.Logger.Level.ERROR, "The backend failed.", failure);
    response.fail(new StatusException(GrpcStatus.INTERNAL, "The backend failed."));
  }
}
