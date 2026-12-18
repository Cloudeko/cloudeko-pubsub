package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionResponse;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Deletes a subscription of the broker of the connection, and its deliveries.
 */
final class DeleteSubscriptionHandler extends PubSubHandler<DeleteSubscriptionRequest, DeleteSubscriptionResponse> {

  @Override
  public void handle(GrpcServerRequest<DeleteSubscriptionRequest, DeleteSubscriptionResponse> request) {
    Connection connection = connection();
    request.handler(deleteRequest -> connection.getBroker().deleteSubscription(deleteRequest)
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
