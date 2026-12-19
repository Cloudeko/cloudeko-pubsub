package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.GetSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.grpc.server.GrpcServerRequest;

final class GetSubscriptionHandler extends PubSubHandler<GetSubscriptionRequest, Subscription> {

  @Override
  public void handle(GrpcServerRequest<GetSubscriptionRequest, Subscription> request) {
    ServiceBroker broker = getConnection().getBroker();
    request.handler(getRequest -> {
      checkName("name", getRequest.getName());
      broker.getSubscription(getRequest.getName())
          .onSuccess(request.response()::end)
          .onFailure(failure -> fail(request.response(), failure));
    });
  }
}
