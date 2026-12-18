package dev.cloudeko.pubsub.tests;

import io.vertx.grpc.common.GrpcStatus;

public final class ServiceFailure extends RuntimeException {

  private final GrpcStatus status;

  public ServiceFailure(GrpcStatus status, String message) {
    super(status + ": " + message);
    this.status = status;
  }

  public GrpcStatus getStatus() {
    return status;
  }
}
