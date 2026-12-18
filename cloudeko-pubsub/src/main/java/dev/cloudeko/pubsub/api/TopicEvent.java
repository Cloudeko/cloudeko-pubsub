package dev.cloudeko.pubsub.api;

import com.google.protobuf.Timestamp;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.PublishRequest;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/**
 * The topic and the event of a {@code Publish}, checked, with every attribute of the event that the service sets
 * filled in. When the event has none, the service sets its {@code id} to a random UUID, its {@code source} to
 * {@code /brokers/<BROKER>/topics/<TOPIC>}, its {@code spec_version} to {@code 1.0}, and its attribute {@code time}
 * to now.
 *
 * @param topic the topic
 * @param event the event, filled in
 */
public record TopicEvent(String topic, Event event) {

  /**
   * The most bytes of an event = {@value}, 1 MiB
   */
  public static final int MAXIMUM_EVENT_BYTES = 1 << 20;

  private static final Pattern ATTRIBUTE_NAME = Pattern.compile("[a-z0-9]{1,20}");
  private static final Set<String> FIELD_NAMES = Set.of("id", "source", "specversion", "type", "data");
  private static final String TIME = "time";

  /**
   * Checks a {@code Publish}, and fills in its event.
   *
   * @param request the request
   * @param broker the name of the broker of the request
   * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the request is not valid
   */
  public TopicEvent(PublishRequest request, String broker) {
    this(new ResourceName("topic", request.getTopic()).name(), new EventField(request).toEvent(broker));
  }

  /**
   * The field {@code event} of a {@code Publish}.
   *
   * @param request the request
   */
  record EventField(PublishRequest request) {

    /**
     * Returns the event of the request, filled in.
     *
     * @param broker the name of the broker of the call
     * @return the event
     * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the event is not valid
     */
    Event toEvent(String broker) {
      if (!request.hasEvent()) {
        throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'event' must be set.");
      }
      Event event = request.getEvent();
      if (event.getSerializedSize() > MAXIMUM_EVENT_BYTES) {
        throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'event' must be at most " + MAXIMUM_EVENT_BYTES
            + " bytes, not " + event.getSerializedSize() + " bytes.");
      }
      if (event.getType().isEmpty()) {
        throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'event.type' must not be empty.");
      }
      for (String name : event.getAttributesMap().keySet()) {
        if (!ATTRIBUTE_NAME.matcher(name).matches()) {
          throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Attribute '" + name + "' of field"
              + " 'event.attributes' must be 1 to 20 lower-case letters and digits.");
        }
        if (FIELD_NAMES.contains(name)) {
          throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Attribute '" + name + "' of field"
              + " 'event.attributes' is a field of the event: set field 'event." + name + "'.");
        }
      }
      Event.Builder builder = event.toBuilder();
      if (event.getId().isEmpty()) {
        builder.setId(UUID.randomUUID().toString());
      }
      if (event.getSource().isEmpty()) {
        builder.setSource("/brokers/" + broker + "/topics/" + request.getTopic());
      }
      if (event.getSpecVersion().isEmpty()) {
        builder.setSpecVersion("1.0");
      }
      if (!event.containsAttributes(TIME)) {
        Instant now = Instant.now();
        builder.putAttributes(TIME, AttributeValue.newBuilder().setCeTimestamp(Timestamp.newBuilder().setSeconds(now
            .getEpochSecond()).setNanos(now.getNano())).build());
      }
      return builder.build();
    }
  }
}
