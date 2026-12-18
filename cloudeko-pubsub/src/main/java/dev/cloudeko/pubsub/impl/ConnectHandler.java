package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.ConnectSettings;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Connects a caller to a broker of a backend, and answers the token of the connection.
 */
final class ConnectHandler extends PubSubHandler<ConnectRequest, dev.cloudeko.pubsub.api.v1.Connection> {

  private final PubSubGrpcService service;

  ConnectHandler(PubSubGrpcService service) {
    this.service = service;
  }

  @Override
  public void handle(GrpcServerRequest<ConnectRequest, dev.cloudeko.pubsub.api.v1.Connection> request) {
    request.handler(connectRequest -> service.connect(new ConnectSettings(connectRequest))
        .map(Connection::toProtobuf)
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
