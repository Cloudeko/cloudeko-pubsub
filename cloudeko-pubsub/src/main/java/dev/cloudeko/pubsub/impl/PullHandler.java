package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.PullRequest;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;

final class PullHandler extends PubSubHandler<PullRequest, Delivery> {

  @Override
  public void handle(GrpcServerRequest<PullRequest, Delivery> request) {
    Connection connection = getConnection();
    request.handler(pullRequest -> {
      checkName("name", pullRequest.getName());
      connection.getBroker().pull(pullRequest.getName())
          .onSuccess(stream -> sendDeliveries(connection, stream, request.response()))
          .onFailure(failure -> fail(request.response(), failure));
    });
  }

  private void sendDeliveries(Connection connection, DeliveryStream stream,
      GrpcServerResponse<PullRequest, Delivery> response) {
    connection.holdOpen(stream);
    response.exceptionHandler(_ -> stream.close());
    response.writeHead();
    stream.getEnd().onFailure(failure -> fail(response, failure));
    stream.pipe().endOnFailure(false).to(response).onComplete(_ -> stream.close());
  }
}
