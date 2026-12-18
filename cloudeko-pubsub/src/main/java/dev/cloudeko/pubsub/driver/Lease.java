package dev.cloudeko.pubsub.driver;

import dev.cloudeko.pubsub.api.v1.Event;
import java.time.Instant;

/**
 * A delivery that one stream of a subscription holds until its deadline. Until then, no other stream gets the event,
 * and {@link Broker#acknowledge} of its id takes effect. After the deadline, the delivery counts as {@code RETRY}.
 *
 * @param deliveryId the id of the delivery, which an acknowledgment names
 * @param attempt how many times the broker sent the event to the subscription, 1 on the first send
 * @param event the event
 * @param deadline when the lease ends
 */
public record Lease(String deliveryId, int attempt, Event event, Instant deadline) {
}
