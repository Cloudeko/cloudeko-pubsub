package dev.cloudeko.pubsub.driver;

import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest.Action;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.Subscription;
import io.vertx.core.Future;
import java.util.List;
import java.util.Optional;

/**
 * One broker of a {@link Backend}: its subscriptions, and the events that wait for each of them.
 *
 * <h2><a id="events">Events</a></h2>
 *
 * <p>
 * A broker keeps an event once for each subscription of its topic at the time it is published, as a <i>delivery</i>.
 * A delivery is <i>due</i> from the time it is published, and again after each {@code RETRY}. A topic with no
 * subscription takes an event and keeps nothing. An event goes once its last delivery goes.
 *
 * <h2><a id="leases">Leases</a></h2>
 *
 * <p>
 * {@link #lease} gives due deliveries to one stream until their deadline, the time of the lease plus the
 * {@code acknowledge_deadline} of the subscription. Two leases never give one delivery at the same time, also when two
 * services share one database. A delivery whose deadline passes without an acknowledgment counts as {@code RETRY},
 * at the deadline, and a later lease applies it. The broker applies the rules of
 * {@link dev.cloudeko.pubsub.delivery.DeliveryPolicy} to each acknowledgment.
 *
 * <h2><a id="failures">Failures</a></h2>
 *
 * <p>
 * A broker fails with an {@link io.vertx.grpc.server.StatusException} for what the caller did wrong, with a message
 * that names the subscription or the delivery, and with the failure of its storage otherwise.
 *
 * <h2><a id="threads">Threads</a></h2>
 *
 * <p>
 * The service calls a broker on its own event loop. Calls run at the same time: a call does not wait for the one
 * before it to complete.
 *
 * @see Lease
 */
public interface Broker {

  /**
   * @return the name of the broker, such as {@code main}
   */
  String getName();

  /**
   * Publishes an event: keeps it for each subscription of the topic, due at once.
   *
   * @param topic the topic, a valid name
   * @param event the event, with its id, source, specification version and time set
   * @return the id of the event once the broker holds it
   */
  Future<String> publish(String topic, Event event);

  /**
   * Creates a subscription, or returns the subscription of that name when one exists, whatever its settings.
   *
   * @param settings the subscription, valid, with every default filled in
   * @return the subscription that the broker has under the name
   */
  Future<Subscription> createSubscription(Subscription settings);

  /**
   * Returns a subscription.
   *
   * @param name the name of the subscription
   * @return the subscription, or empty when the broker has none of that name
   */
  Future<Optional<Subscription>> getSubscription(String name);

  /**
   * Lists the subscriptions of the broker.
   *
   * @return the subscriptions, by name
   */
  Future<List<Subscription>> listSubscriptions();

  /**
   * Deletes a subscription and its deliveries.
   *
   * @param name the name of the subscription
   * @return {@code true} once the subscription is deleted, or {@code false} when the broker has none of that name
   */
  Future<Boolean> deleteSubscription(String name);

  /**
   * Leases due deliveries of a subscription, oldest due first, until their deadline. It first applies {@code RETRY}
   * to each due delivery whose lease has ended. It fails with:
   * <ul>
   * <li>{@link io.vertx.grpc.server.StatusException} {@code NOT_FOUND} when the broker has no subscription of that
   * name</li>
   * </ul>
   *
   * @param subscription the name of the subscription
   * @param count the most deliveries to lease, at least 1
   * @return the leases, none when no delivery is due, or a failure as listed above
   */
  Future<List<Lease>> lease(String subscription, int count);

  /**
   * Acknowledges a leased delivery, as {@link dev.cloudeko.pubsub.delivery.DeliveryPolicy} applies the action. It
   * fails with:
   * <ul>
   * <li>{@link io.vertx.grpc.server.StatusException} {@code NOT_FOUND} when the broker has no subscription of that
   * name</li>
   * <li>{@link io.vertx.grpc.server.StatusException} {@code FAILED_PRECONDITION} when the subscription has no leased
   * delivery of that id, or its lease has ended</li>
   * </ul>
   *
   * @param subscription the name of the subscription
   * @param deliveryId the id of the delivery, as its {@link Lease} gave it
   * @param action {@code ACCEPT}, {@code RETRY} or {@code REJECT}
   * @return done once the broker applied the action, or a failure as listed above
   */
  Future<Void> acknowledge(String subscription, String deliveryId, Action action);
}
