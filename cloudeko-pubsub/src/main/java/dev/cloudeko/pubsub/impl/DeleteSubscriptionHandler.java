package dev.cloudeko.pubsub.impl;

import com.google.protobuf.Empty;
import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionRequest;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.grpc.server.GrpcServerRequest;

final class DeleteSubscriptionHandler extends PubSubHandler<DeleteSubscriptionRequest, Empty> {

  @Override
  public void handle(GrpcServerRequest<DeleteSubscriptionRequest, Empty> request) {
    ServiceBroker broker = getConnection().getBroker();
    request.handler(deleteRequest -> {
      checkName("name", deleteRequest.getName());
      broker.deleteSubscription(deleteRequest.getName())
          .map(Empty.getDefaultInstance())
          .onSuccess(request.response()::end)
          .onFailure(failure -> fail(request.response(), failure));
    });
  }
}
