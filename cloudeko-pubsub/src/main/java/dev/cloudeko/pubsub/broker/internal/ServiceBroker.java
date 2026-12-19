package dev.cloudeko.pubsub.broker.internal;

import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Future;
import java.time.Duration;
import java.util.List;

/**
 * A driver's broker as the service serves it, shared by every connection to it. Publishing wakes the streams of the
 * topic's subscriptions, an acknowledgment frees room in the subscription's streams, and deleting a subscription ends
 * its streams with {@code NOT_FOUND}.
 */
public interface ServiceBroker {

  String getName();

  Future<String> publish(String topic, Event event);

  Future<Subscription> createSubscription(Subscription subscription);

  Future<Subscription> getSubscription(String name);

  Future<List<Subscription>> listSubscriptions();

  Future<Void> deleteSubscription(String name);

  Future<Void> acknowledge(String subscription, List<String> acknowledgeIds);

  Future<Void> setDeadline(String subscription, List<String> acknowledgeIds, Duration deadline);

  Future<DeliveryStream> pull(String subscription);
}
