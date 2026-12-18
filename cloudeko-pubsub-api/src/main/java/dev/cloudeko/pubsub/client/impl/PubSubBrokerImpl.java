package dev.cloudeko.pubsub.client.impl;

import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.api.v1.Connection;
import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.DisconnectRequest;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcClient;
import dev.cloudeko.pubsub.api.v1.PublishRequest;
import dev.cloudeko.pubsub.api.v1.PublishResponse;
import dev.cloudeko.pubsub.api.v1.StreamEventsRequest;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.client.ConnectOptions;
import dev.cloudeko.pubsub.client.PubSubBroker;
import dev.cloudeko.pubsub.client.PubSubEvent;
import dev.cloudeko.pubsub.client.PubSubException;
import dev.cloudeko.pubsub.client.PubSubSubscription;
import dev.cloudeko.pubsub.client.SubscriptionOptions;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.grpc.client.GrpcClientResponse;
import io.vertx.grpc.common.GrpcStatus;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * A {@link PubSubBroker}: the token of its current connection, and the subscriptions it made, which it closes when it
 * closes. A call that fails with {@code UNAUTHENTICATED} connects again, once for every call that used the same
 * token, and repeats.
 */
final class PubSubBrokerImpl implements PubSubBroker {

  private final PubSubClientImpl client;
  private final String name;
  private final ConnectOptions options;
  private final Set<PubSubSubscriptionImpl> subscriptions = ConcurrentHashMap.newKeySet();
  private Future<String> token;
  private boolean isClosed;

  PubSubBrokerImpl(PubSubClientImpl client, String name, ConnectOptions options) {
    this.client = client;
    this.name = name;
    this.options = options;
  }

  /**
   * Opens the first connection of the broker.
   *
   * @return done once the service returned the token, or the failure of {@code Connect}
   */
  synchronized Future<Void> connect() {
    ConnectRequest request;
    try {
      request = new ConnectOptionsRequest(name, options).toRequest();
    } catch (IllegalArgumentException failure) {
      token = Future.failedFuture(failure);
      return Future.failedFuture(failure);
    }
    token = client.send(PubSubServiceGrpcClient.Connect, request, null).map(Connection::getToken);
    return token.mapEmpty();
  }

  @Override
  public String getName() {
    return name;
  }

  @Override
  public Future<String> publish(String topic, PubSubEvent event) {
    Event outgoingEvent = new OutgoingEvent(event).toEvent();
    PublishRequest request = PublishRequest.newBuilder().setTopic(topic).setEvent(outgoingEvent).build();
    return sendWithToken(token -> client.send(PubSubServiceGrpcClient.Publish, request, token))
        .map(PublishResponse::getEventId);
  }

  @Override
  public Future<PubSubSubscription> subscription(SubscriptionOptions options) {
    Subscription request;
    try {
      request = new SubscriptionOptionsRequest(options).toSubscription();
    } catch (IllegalArgumentException failure) {
      return Future.failedFuture(failure);
    }
    return sendWithToken(token -> client.send(PubSubServiceGrpcClient.CreateSubscription, request, token))
        .map(this::addSubscription);
  }

  @Override
  public Future<Boolean> deleteSubscription(String name) {
    DeleteSubscriptionRequest request = DeleteSubscriptionRequest.newBuilder().setName(name).build();
    return sendWithToken(token -> client.send(PubSubServiceGrpcClient.DeleteSubscription, request, token))
        .map(true)
        .recover(failure -> hasStatus(failure, GrpcStatus.NOT_FOUND) ? Future.succeededFuture(false)
            : Future.failedFuture(failure));
  }

  @Override
  public Future<Void> close() {
    Future<String> connectionToken;
    synchronized (this) {
      isClosed = true;
      connectionToken = token;
    }
    client.forget(this);
    List<Future<Void>> closures = List.copyOf(subscriptions).stream().map(PubSubSubscriptionImpl::close).toList();
    return Future.join(closures)
        .compose(_ -> connectionToken)
        .compose(this::disconnect)
        .recover(failure -> hasStatus(failure, GrpcStatus.UNAUTHENTICATED) ? Future.succeededFuture()
            : Future.failedFuture(failure));
  }

  /**
   * @return the Vert.x instance of the client
   */
  Vertx getVertx() {
    return client.getVertx();
  }

  /**
   * Opens a stream of the events of a subscription.
   *
   * @param subscription the name of the subscription
   * @return the response, whose messages are the deliveries
   */
  Future<GrpcClientResponse<StreamEventsRequest, Delivery>> streamEvents(String subscription) {
    StreamEventsRequest request = StreamEventsRequest.newBuilder().setName(subscription).build();
    return sendWithToken(token -> client.openResponse(PubSubServiceGrpcClient.StreamEvents, request, token));
  }

  /**
   * Acknowledges a delivery.
   *
   * @param request the acknowledgment
   * @return done once the service applied it
   */
  Future<Void> acknowledge(AcknowledgeRequest request) {
    return sendWithToken(token -> client.send(PubSubServiceGrpcClient.Acknowledge, request, token)).mapEmpty();
  }

  /**
   * Stops keeping a subscription that closed.
   *
   * @param subscription the subscription
   */
  void forget(PubSubSubscriptionImpl subscription) {
    subscriptions.remove(subscription);
  }

  private PubSubSubscription addSubscription(Subscription subscription) {
    PubSubSubscriptionImpl pubSubSubscription = new PubSubSubscriptionImpl(this, subscription.getName());
    subscriptions.add(pubSubSubscription);
    return pubSubSubscription;
  }

  private Future<Void> disconnect(String token) {
    return client.send(PubSubServiceGrpcClient.Disconnect, DisconnectRequest.getDefaultInstance(), token).mapEmpty();
  }

  private <Result> Future<Result> sendWithToken(Function<String, Future<Result>> request) {
    Future<String> requestToken;
    synchronized (this) {
      if (isClosed) {
        return Future.failedFuture(new IllegalStateException("Broker '" + name + "' is closed."));
      }
      requestToken = token.failed() ? connectAgain(token) : token;
    }
    return requestToken.compose(request).recover(failure -> hasStatus(failure, GrpcStatus.UNAUTHENTICATED)
        ? connectAgain(requestToken).compose(request)
        : Future.failedFuture(failure));
  }

  private synchronized Future<String> connectAgain(Future<String> staleToken) {
    if (token == staleToken) {
      connect();
    }
    return token;
  }

  private boolean hasStatus(Throwable failure, GrpcStatus status) {
    return failure instanceof PubSubException pubSubException && pubSubException.getStatus() == status;
  }
}
