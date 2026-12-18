package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.api.v1.AcknowledgeResponse;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Applies an action to a delivery of a subscription of the broker of the connection.
 */
final class AcknowledgeHandler extends PubSubHandler<AcknowledgeRequest, AcknowledgeResponse> {

  @Override
  public void handle(GrpcServerRequest<AcknowledgeRequest, AcknowledgeResponse> request) {
    Connection connection = connection();
    request.handler(acknowledgeRequest -> connection.getBroker().acknowledge(acknowledgeRequest)
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
