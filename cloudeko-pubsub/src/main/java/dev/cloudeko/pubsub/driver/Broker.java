package dev.cloudeko.pubsub.driver;

import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Future;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Keeps a broker's subscriptions and the events that wait for them.
 *
 * <p>
 * Publishing keeps an event once for each subscription that its topic has at that moment, as a delivery that is due at
 * once. A topic with no subscription keeps nothing. An event goes with its last delivery.
 *
 * <p>
 * {@link #lease} gives due deliveries to one stream until the subscription's {@code acknowledge_deadline} passes. Two
 * leases never hold the same delivery, also when two services share a database. A delivery whose lease ends without an
 * acknowledgment is retried at its deadline, by the next lease. The broker applies
 * {@link dev.cloudeko.pubsub.delivery.DeliveryPolicy} to every acknowledgment and deadline.
 *
 * <p>
 * {@link #acknowledge} and {@link #setDeadline} check every id first, and change nothing when one fails. A broker fails
 * with an {@link io.vertx.grpc.server.StatusException} naming the subscription or the acknowledge id for a caller's
 * mistake, and with its storage's failure otherwise. The service calls it on its event loop, and calls may overlap.
 */
public interface Broker {

  /**
   * @return the broker's name, such as {@code main}
   */
  String getName();

  /**
   * Keeps an event for each subscription of its topic, due at once.
   *
   * @param topic a valid topic name
   * @param event the event, with its id, source, spec version and time set
   * @return the event's id once the broker holds it
   */
  Future<String> publish(String topic, Event event);

  /**
   * Creates a subscription, or returns the existing one of that name, whatever its fields.
   *
   * @param subscription a valid subscription, with its defaults filled in
   * @return the subscription that the broker has under the name
   */
  Future<Subscription> createSubscription(Subscription subscription);

  /**
   * @param name the subscription's name
   * @return the subscription, or empty when there is none
   */
  Future<Optional<Subscription>> getSubscription(String name);

  /**
   * @return the broker's subscriptions, by name
   */
  Future<List<Subscription>> listSubscriptions();

  /**
   * Deletes a subscription and its deliveries.
   *
   * @param name the subscription's name
   * @return {@code true} once it is deleted, or {@code false} when there is none
   */
  Future<Boolean> deleteSubscription(String name);

  /**
   * Leases a subscription's due deliveries, oldest first, after it retries every lease that ended. It fails with
   * {@code NOT_FOUND} when there is no such subscription.
   *
   * @param subscription the subscription's name
   * @param count the most deliveries to lease, at least 1
   * @return the leases, empty when nothing is due
   */
  Future<List<Lease>> lease(String subscription, int count);

  /**
   * Forgets leased deliveries, or none when one id fails. It fails with {@code NOT_FOUND} when there is no such
   * subscription, and with {@code FAILED_PRECONDITION} naming the first id whose lease is unknown or ended.
   *
   * @param subscription the subscription's name
   * @param acknowledgeIds the {@link Lease} ids, at least one, each once
   * @return done once every delivery is forgotten
   */
  Future<Void> acknowledge(String subscription, List<String> acknowledgeIds);

  /**
   * Moves the deliveries' deadlines to a time from now, or retries them for 0, as
   * {@link dev.cloudeko.pubsub.delivery.DeliveryPolicy#setDeadline} does. It changes none when one fails, and fails as
   * {@link #acknowledge} does.
   *
   * @param subscription the subscription's name
   * @param acknowledgeIds the {@link Lease} ids, at least one, each once
   * @param deadline how long from now the leases last: 0 to 600 s
   * @return done once every delivery changed
   */
  Future<Void> setDeadline(String subscription, List<String> acknowledgeIds, Duration deadline);
}
