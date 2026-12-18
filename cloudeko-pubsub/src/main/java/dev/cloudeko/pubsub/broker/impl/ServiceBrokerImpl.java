package dev.cloudeko.pubsub.broker.impl;

import dev.cloudeko.pubsub.api.ResourceName;
import dev.cloudeko.pubsub.api.SubscriptionSettings;
import dev.cloudeko.pubsub.api.TopicEvent;
import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.api.v1.AcknowledgeResponse;
import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.DeleteSubscriptionResponse;
import dev.cloudeko.pubsub.api.v1.GetSubscriptionRequest;
import dev.cloudeko.pubsub.api.v1.ListSubscriptionsResponse;
import dev.cloudeko.pubsub.api.v1.PublishRequest;
import dev.cloudeko.pubsub.api.v1.PublishResponse;
import dev.cloudeko.pubsub.api.v1.StreamEventsRequest;
import dev.cloudeko.pubsub.api.v1.Subscription;
import dev.cloudeko.pubsub.broker.internal.DeliveryStream;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import dev.cloudeko.pubsub.driver.Broker;
import io.vertx.core.Future;
import io.vertx.core.Vertx;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The {@link ServiceBroker} over a broker of a driver. It has the subscriptions that have open streams, by name. A
 * subscription leaves once its last stream ends.
 */
public final class ServiceBrokerImpl implements ServiceBroker {

  private final Vertx vertx;
  private final Broker broker;
  private final Map<String, ServiceSubscription> subscriptionByName = new HashMap<>();

  public ServiceBrokerImpl(Vertx vertx, Broker broker) {
    this.vertx = vertx;
    this.broker = broker;
  }

  @Override
  public String getName() {
    return broker.getName();
  }

  @Override
  public Future<PublishResponse> publish(PublishRequest request) {
    TopicEvent topicEvent = new TopicEvent(request, broker.getName());
    return broker.publish(topicEvent.topic(), topicEvent.event())
        .onSuccess(_ -> wake(topicEvent.topic()))
        .map(id -> PublishResponse.newBuilder().setEventId(id).build());
  }

  @Override
  public Future<Subscription> createSubscription(Subscription request) {
    Subscription settings = new SubscriptionSettings(request).subscription();
    StatusException conflict = new StatusException(GrpcStatus.ALREADY_EXISTS, "Subscription '" + settings.getName()
        + "' exists with other settings.");
    return broker.createSubscription(settings).compose(subscription -> subscription.equals(settings)
        ? Future.succeededFuture(subscription)
        : Future.failedFuture(conflict));
  }

  @Override
  public Future<Subscription> getSubscription(GetSubscriptionRequest request) {
    return findSubscription(new ResourceName("name", request.getName()).name());
  }

  @Override
  public Future<ListSubscriptionsResponse> listSubscriptions() {
    return broker.listSubscriptions()
        .map(subscriptions -> ListSubscriptionsResponse.newBuilder().addAllSubscriptions(subscriptions).build());
  }

  @Override
  public Future<DeleteSubscriptionResponse> deleteSubscription(DeleteSubscriptionRequest request) {
    String name = new ResourceName("name", request.getName()).name();
    StatusException unknownSubscription = new StatusException(GrpcStatus.NOT_FOUND, "Subscription '" + name
        + "' does not exist.");
    return broker.deleteSubscription(name)
        .compose(isDeleted -> isDeleted ? Future.succeededFuture() : Future.failedFuture(unknownSubscription))
        .onSuccess(_ -> fail(name, unknownSubscription))
        .map(DeleteSubscriptionResponse.getDefaultInstance());
  }

  @Override
  public Future<AcknowledgeResponse> acknowledge(AcknowledgeRequest request) {
    String name = new ResourceName("name", request.getName()).name();
    if (request.getDeliveryId().isEmpty()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'delivery_id' must not be empty.");
    }
    if (request.getAction() == AcknowledgeRequest.Action.ACTION_UNSPECIFIED
        || request.getAction() == AcknowledgeRequest.Action.UNRECOGNIZED) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'action' must be 'ACCEPT', 'RETRY' or 'REJECT'.");
    }
    return broker.acknowledge(name, request.getDeliveryId(), request.getAction())
        .onSuccess(_ -> forget(name, request.getDeliveryId()))
        .map(AcknowledgeResponse.getDefaultInstance());
  }

  @Override
  public Future<DeliveryStream> stream(StreamEventsRequest request) {
    String name = new ResourceName("name", request.getName()).name();
    return findSubscription(name).map(this::stream);
  }

  private DeliveryStream stream(Subscription settings) {
    String name = settings.getName();
    ServiceSubscription subscription = subscriptionByName.computeIfAbsent(name, _ -> new ServiceSubscription(vertx,
        broker, settings));
    DeliveryStream stream = subscription.stream();
    stream.getEnd().onComplete(_ -> removeWithoutStreams(subscription));
    return stream;
  }

  private void removeWithoutStreams(ServiceSubscription subscription) {
    if (!subscription.hasStreams()) {
      subscriptionByName.remove(subscription.getName(), subscription);
    }
  }

  private void wake(String topic) {
    List.copyOf(subscriptionByName.values()).stream()
        .filter(subscription -> subscription.hasTopic(topic))
        .forEach(ServiceSubscription::wake);
  }

  private void forget(String name, String deliveryId) {
    ServiceSubscription subscription = subscriptionByName.get(name);
    if (subscription != null) {
      subscription.forget(deliveryId);
    }
  }

  private void fail(String name, Throwable failure) {
    ServiceSubscription subscription = subscriptionByName.get(name);
    if (subscription != null) {
      subscription.fail(failure);
    }
  }

  private Future<Subscription> findSubscription(String name) {
    StatusException unknownSubscription = new StatusException(GrpcStatus.NOT_FOUND, "Subscription '" + name
        + "' does not exist.");
    return broker.getSubscription(name).map(subscription -> subscription.orElseThrow(() -> unknownSubscription));
  }
}
