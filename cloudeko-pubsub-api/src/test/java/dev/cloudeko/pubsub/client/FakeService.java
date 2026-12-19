package dev.cloudeko.pubsub.client;

import com.google.protobuf.Empty;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.Connection;
import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcService;
import dev.cloudeko.pubsub.api.v1.PublishResponse;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.net.SocketAddress;
import io.vertx.grpc.server.GrpcServer;

final class FakeService {

  private final Promise<ConnectRequest> connectRequest = Promise.promise();
  private final Promise<Subscription> subscription = Promise.promise();
  private final Promise<Event> publishedEvent = Promise.promise();
  private final HttpServer server;
  private Event pulledEvent = Event.getDefaultInstance();

  FakeService(Vertx vertx) {
    GrpcServer grpcServer = GrpcServer.server(vertx);
    grpcServer.callHandler(PubSubServiceGrpcService.Connect, request -> request.handler(message -> {
      connectRequest.tryComplete(message);
      request.response().end(Connection.newBuilder().setToken("token").setBroker(message.getBroker()).build());
    }));
    grpcServer.callHandler(PubSubServiceGrpcService.CreateSubscription, request -> request.handler(message -> {
      subscription.tryComplete(message);
      request.response().end(message);
    }));
    grpcServer.callHandler(PubSubServiceGrpcService.Publish, request -> request.handler(message -> {
      publishedEvent.tryComplete(message.getEvent());
      request.response().end(PublishResponse.newBuilder().setEventId("order-1").build());
    }));
    grpcServer.callHandler(PubSubServiceGrpcService.Disconnect, request -> request.handler(_ -> request.response().end(
        Empty.getDefaultInstance())));
    grpcServer.callHandler(PubSubServiceGrpcService.Pull, request -> request.handler(_ -> request.response().write(
        Delivery.newBuilder().setAcknowledgeId("lease:order-1").setAttempt(1).setEvent(pulledEvent).build())));
    server = vertx.createHttpServer().requestHandler(grpcServer);
  }

  Future<HttpServer> listen(String socket) {
    return server.listen(SocketAddress.domainSocketAddress(socket));
  }

  Future<ConnectRequest> getConnectRequest() {
    return connectRequest.future();
  }

  Future<Subscription> getSubscription() {
    return subscription.future();
  }

  Future<Event> getPublishedEvent() {
    return publishedEvent.future();
  }

  void setPulledEvent(Event event) {
    pulledEvent = event;
  }
}
