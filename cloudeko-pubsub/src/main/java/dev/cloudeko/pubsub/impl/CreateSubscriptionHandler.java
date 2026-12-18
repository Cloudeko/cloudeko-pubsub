package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;

/**
 * Creates a subscription of the broker of the connection, or answers the one that exists with the same settings.
 */
final class CreateSubscriptionHandler extends PubSubHandler<Subscription, Subscription> {

  @Override
  public void handle(GrpcServerRequest<Subscription, Subscription> request) {
    Connection connection = connection();
    request.handler(subscription -> connection.getBroker().createSubscription(subscription)
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
