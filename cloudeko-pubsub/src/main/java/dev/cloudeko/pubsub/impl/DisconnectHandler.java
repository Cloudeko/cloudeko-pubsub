package dev.cloudeko.pubsub.impl;

import com.google.protobuf.Empty;
import dev.cloudeko.pubsub.api.v1.DisconnectRequest;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

final class DisconnectHandler extends PubSubHandler<DisconnectRequest, Empty> {

  @Override
  public void handle(GrpcServerRequest<DisconnectRequest, Empty> request) {
    Connection connection = getConnection();
    request.handler(_ -> connection.end()
        .map(Empty.getDefaultInstance())
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
