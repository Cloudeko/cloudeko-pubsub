package dev.cloudeko.pubsub.client;

import io.vertx.core.VertxException;
import io.vertx.grpc.common.GrpcStatus;

/**
 * A call that the service failed: the gRPC status and the message that the service sent. A failure that is not the
 * service's, such as a service that does not run, is the one Vert.x gives.
 */
public final class PubSubException extends VertxException {

  private final GrpcStatus status;

  public PubSubException(GrpcStatus status, String message) {
    super(message, true);
    this.status = status;
  }

  /**
   * Returns the status of the call, such as {@link GrpcStatus#NOT_FOUND}.
   *
   * @return the status
   */
  public GrpcStatus getStatus() {
    return status;
  }
}
