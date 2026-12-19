package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.VertxGen;
import io.vertx.core.Future;

/**
 * A connection to one broker. A call that fails with {@code UNAUTHENTICATED}, because the connection ended or the
 * service restarted, connects again and is sent once more. A call that the service fails ends with a
 * {@link PubSubException}.
 */
@VertxGen
public interface PubSubBroker {

  /**
   * @return the broker's name
   */
  String getName();

  /**
   * Publishes an event. Every subscription that the topic has at that moment gets it. A topic with no subscription
   * keeps nothing.
   *
   * @param topic the topic: 1 to 255 letters, digits, {@code .}, {@code _}, {@code -} and {@code /}, starting with a
   * letter or a digit
   * @param event the event, with a type, at most 1 MiB
   * @return the event's id once the broker holds it
   */
  Future<String> publish(String topic, PubSubEvent event);

  /**
   * Creates a subscription when it is missing, and returns its events. It fails with {@code ALREADY_EXISTS} when one of
   * that name has other fields, and with an {@link IllegalArgumentException} naming the field when the options are not
   * valid.
   *
   * @param options the subscription
   * @return the subscription's events, which start when a handler is set
   */
  Future<PubSubSubscription> subscription(SubscriptionOptions options);

  /**
   * Deletes a subscription and the events that wait for it. Its streams end with {@code NOT_FOUND}.
   *
   * @param name the subscription's name
   * @return {@code true} once it is deleted, or {@code false} when there is none
   */
  Future<Boolean> deleteSubscription(String name);

  /**
   * Closes the broker's subscriptions and ends the connection.
   *
   * @return done once the connection ended
   */
  Future<Void> close();
}
