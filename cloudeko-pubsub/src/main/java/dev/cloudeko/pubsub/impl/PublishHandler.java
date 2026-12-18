package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.PublishRequest;
import dev.cloudeko.pubsub.api.v1.PublishResponse;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Publishes an event to a topic of the broker of the connection.
 */
final class PublishHandler extends PubSubHandler<PublishRequest, PublishResponse> {

  @Override
  public void handle(GrpcServerRequest<PublishRequest, PublishResponse> request) {
    Connection connection = connection();
    request.handler(publishRequest -> connection.getBroker().publish(publishRequest)
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
