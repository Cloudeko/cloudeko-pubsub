package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.DisconnectRequest;
import dev.cloudeko.pubsub.api.v1.DisconnectResponse;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Ends the connection of the call: its streams end, and its backend closes when no other connection uses it.
 */
final class DisconnectHandler extends PubSubHandler<DisconnectRequest, DisconnectResponse> {

  @Override
  public void handle(GrpcServerRequest<DisconnectRequest, DisconnectResponse> request) {
    Connection connection = connection();
    request.handler(_ -> connection.end()
        .onSuccess(_ -> request.response().end(DisconnectResponse.getDefaultInstance()))
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
