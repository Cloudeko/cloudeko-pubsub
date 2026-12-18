package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.GetStatusRequest;
import dev.cloudeko.pubsub.api.v1.GetStatusResponse;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Answers the version of the service, and how many connections and open backends it has.
 */
final class GetStatusHandler extends PubSubHandler<GetStatusRequest, GetStatusResponse> {

  private final PubSubGrpcService service;

  GetStatusHandler(PubSubGrpcService service) {
    this.service = service;
  }

  @Override
  public void handle(GrpcServerRequest<GetStatusRequest, GetStatusResponse> request) {
    request.handler(_ -> request.response().end(GetStatusResponse.newBuilder()
        .setVersion(Version.VERSION)
        .setConnectionCount(service.getConnectionCount())
        .setBackendCount(service.getBackendCount())
        .build()));
  }
}
