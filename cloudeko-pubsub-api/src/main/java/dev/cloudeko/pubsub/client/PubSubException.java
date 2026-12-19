package dev.cloudeko.pubsub.client;

import io.vertx.core.VertxException;
import io.vertx.grpc.common.GrpcStatus;

/**
 * A call that the service failed, with its gRPC status and message. A failure outside the service, such as a service
 * that does not run, comes as Vert.x gives it.
 */
public final class PubSubException extends VertxException {

  private final GrpcStatus status;

  public PubSubException(GrpcStatus status, String message) {
    super(message, true);
    this.status = status;
  }

  /**
   * @return the call's status, such as {@link GrpcStatus#NOT_FOUND}
   */
  public GrpcStatus getStatus() {
    return status;
  }
}
