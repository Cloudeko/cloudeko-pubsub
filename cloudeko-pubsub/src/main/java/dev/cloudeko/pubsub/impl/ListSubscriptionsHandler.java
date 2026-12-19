package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.ListSubscriptionsRequest;
import dev.cloudeko.pubsub.api.v1.ListSubscriptionsResponse;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.grpc.server.GrpcServerRequest;

final class ListSubscriptionsHandler extends PubSubHandler<ListSubscriptionsRequest, ListSubscriptionsResponse> {

  @Override
  public void handle(GrpcServerRequest<ListSubscriptionsRequest, ListSubscriptionsResponse> request) {
    ServiceBroker broker = getConnection().getBroker();
    request.handler(_ -> broker.listSubscriptions()
        .map(subscriptions -> ListSubscriptionsResponse.newBuilder().addAllSubscriptions(subscriptions).build())
        .onSuccess(request.response()::end)
        .onFailure(failure -> fail(request.response(), failure)));
  }
}
