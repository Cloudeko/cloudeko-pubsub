package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;

/**
 * A connection to one broker. When a call fails with {@code UNAUTHENTICATED}, because the connection ended or the
 * service restarted, it connects again with the options it was given and repeats the call once. A failed call fails
 * with a {@link PubSubException} that carries the status and the message of the service.
 */
@VertxGen
public interface PubSubBroker {

  /**
   * @return the name of the broker
   */
  String getName();

  /**
   * Publishes an event to a topic. Every subscription of the topic at that moment gets it, and a topic with no
   * subscription takes it and keeps nothing.
   *
   * @param topic the topic: 1 to 255 letters, digits, {@code .}, {@code _}, {@code -} and {@code /}, starting with a
   * letter or a digit
   * @param event the event, with its type, and at most 1 MiB
   * @return the id of the event, once the broker holds it
   */
  Future<String> publish(String topic, PubSubEvent event);

  /**
   * Creates a subscription when it is missing, and returns its events. It fails with {@code ALREADY_EXISTS} when a
   * subscription of that name has other settings.
   *
   * @param options the subscription
   * @return the events of the subscription, which start when a handler is set
   */
  Future<PubSubSubscription> subscription(SubscriptionOptions options);

  /**
   * Deletes a subscription and the events that wait for it. Its streams end with {@code NOT_FOUND}.
   *
   * @param name the name of the subscription
   * @return {@code true} once it is deleted, or {@code false} when the broker has no subscription of that name
   */
  Future<Boolean> deleteSubscription(String name);

  /**
   * Ends the connection, and closes its subscriptions.
   *
   * @return done once the connection ended
   */
  Future<Void> close();
}
