package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.GetSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Gets a subscription of the broker of the connection.
 */
final class GetSubscriptionHandler extends PubSubHandler<GetSubscriptionRequest, Subscription> {

  @Override
  public void handle(GrpcServerRequest<GetSubscriptionRequest, Subscription> request) {
    Connection connection = connection();
    request.handler(getRequest -> connection.getBroker().getSubscription(getRequest)
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
