package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.StreamEventsRequest;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.connection.internal.Connection;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;

/**
 * Sends the deliveries of a stream of a subscription until the stream or the call ends. The stream holds its
 * connection open. A stream that fails, such as when its subscription is deleted, fails the call with its status. A
 * call that its caller cancels, or whose response cannot be written, closes its stream, which frees its deliveries.
 */
final class StreamEventsHandler extends PubSubHandler<StreamEventsRequest, Delivery> {

  @Override
  public void handle(GrpcServerRequest<StreamEventsRequest, Delivery> request) {
    Connection connection = connection();
    request.handler(streamRequest -> connection.getBroker().stream(streamRequest)
        .onSuccess(connection::holdOpen)
        .onSuccess(stream -> sendDeliveries(stream, request.response()))
        .onFailure(failure -> fail(request.response(), failure)));
  }

  private void sendDeliveries(DeliveryStream stream, GrpcServerResponse<StreamEventsRequest, Delivery> response) {
    response.exceptionHandler(_ -> stream.close());
    response.writeHead();
    stream.getEnd().onFailure(failure -> fail(response, failure));
    stream.pipe().endOnFailure(false).to(response).onComplete(_ -> stream.close());
  }
}
