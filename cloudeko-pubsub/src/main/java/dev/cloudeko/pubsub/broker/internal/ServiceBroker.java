package dev.cloudeko.pubsub.broker.internal;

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
import dev.cloudeko.pubsub.broker.impl.ServiceBrokerImpl;
import dev.cloudeko.pubsub.driver.Broker;
import io.vertx.core.Future;
import io.vertx.core.Vertx;

/**
 * A broker as the service serves it: the calls of the API on the {@link Broker} of a driver, and the subscriptions
 * that have open streams. Every connection to the broker shares it.
 *
 * <p>
 * Publishing to a topic wakes the streams of the subscriptions of the topic. An acknowledgment gives room to the
 * streams of its subscription. Deleting a subscription ends its streams with {@code NOT_FOUND}. Each stream also wakes
 * once a second, so it leases the deliveries whose wait ended.
 *
 * <p>
 * Each call checks its request first, and fails with a {@link io.vertx.grpc.server.StatusException}
 * {@code INVALID_ARGUMENT} naming the field that is not valid. Every method is called on the event loop of the
 * service.
 */
public interface ServiceBroker {

  /**
   * Creates the broker that the service serves over a broker of a driver.
   *
   * @param vertx the Vert.x instance of the service
   * @param broker the broker of the driver
   * @return the broker
   */
  static ServiceBroker create(Vertx vertx, Broker broker) {
    return new ServiceBrokerImpl(vertx, broker);
  }

  /**
   * @return the name of the broker, such as {@code main}
   */
  String getName();

  /**
   * Publishes an event, with every attribute that the service sets filled in, and wakes the streams of the
   * subscriptions of its topic.
   *
   * @param request the request
   * @return the id of the event once the broker holds it
   */
  Future<PublishResponse> publish(PublishRequest request);

  /**
   * Creates a subscription, with every field that it leaves unset filled in. Creating it again with the same settings
   * returns it. It fails with {@code ALREADY_EXISTS} when the broker has a subscription of that name with other
   * settings.
   *
   * @param request the subscription to create
   * @return the subscription
   */
  Future<Subscription> createSubscription(Subscription request);

  /**
   * Returns a subscription, or fails with {@code NOT_FOUND} when the broker has none of that name.
   *
   * @param request the request
   * @return the subscription
   */
  Future<Subscription> getSubscription(GetSubscriptionRequest request);

  /**
   * @return the subscriptions of the broker, by name
   */
  Future<ListSubscriptionsResponse> listSubscriptions();

  /**
   * Deletes a subscription and its deliveries, and ends its streams with {@code NOT_FOUND}. It fails with
   * {@code NOT_FOUND} when the broker has no subscription of that name.
   *
   * @param request the request
   * @return done once the subscription is deleted
   */
  Future<DeleteSubscriptionResponse> deleteSubscription(DeleteSubscriptionRequest request);

  /**
   * Acknowledges a leased delivery, and gives room to the streams of its subscription. It fails as
   * {@link Broker#acknowledge} does.
   *
   * @param request the request
   * @return done once the broker applied the action
   */
  Future<AcknowledgeResponse> acknowledge(AcknowledgeRequest request);

  /**
   * Starts a stream of the deliveries of a subscription. It fails with {@code NOT_FOUND} when the broker has no
   * subscription of that name.
   *
   * @param request the request
   * @return the stream, which leases nothing until a handler is set
   */
  Future<DeliveryStream> stream(StreamEventsRequest request);
}
