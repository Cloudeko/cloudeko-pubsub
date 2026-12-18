package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.ListSubscriptionsRequest;
import dev.cloudeko.pubsub.api.v1.ListSubscriptionsResponse;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Lists the subscriptions of the broker of the connection by name.
 */
final class ListSubscriptionsHandler extends PubSubHandler<ListSubscriptionsRequest, ListSubscriptionsResponse> {

  @Override
  public void handle(GrpcServerRequest<ListSubscriptionsRequest, ListSubscriptionsResponse> request) {
    Connection connection = connection();
    request.handler(_ -> connection.getBroker().listSubscriptions()
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
