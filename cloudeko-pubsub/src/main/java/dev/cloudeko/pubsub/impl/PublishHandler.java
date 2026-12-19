package dev.cloudeko.pubsub.impl;

import com.google.protobuf.Timestamp;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.api.v1.PublishRequest;
import dev.cloudeko.pubsub.api.v1.PublishResponse;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.StatusException;
import java.time.Instant;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

final class PublishHandler extends PubSubHandler<PublishRequest, PublishResponse> {

  private static final int MAXIMUM_EVENT_BYTES = 1 << 20;
  private static final Pattern ATTRIBUTE_NAME = Pattern.compile("[a-z0-9]{1,20}");
  private static final Set<String> FIELD_NAMES = Set.of("id", "source", "specversion", "type", "data");
  private static final String TIME = "time";

  @Override
  public void handle(GrpcServerRequest<PublishRequest, PublishResponse> request) {
    ServiceBroker broker = getConnection().getBroker();
    request.handler(publishRequest -> {
      checkName("topic", publishRequest.getTopic());
      broker.publish(publishRequest.getTopic(), readEvent(publishRequest, broker.getName()))
          .map(eventId -> PublishResponse.newBuilder().setEventId(eventId).build())
          .onSuccess(request.response()::end)
          .onFailure(failure -> fail(request.response(), failure));
    });
  }

  private Event readEvent(PublishRequest request, String broker) {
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
      builder.putAttributes(TIME, AttributeValue.newBuilder()
          .setCeTimestamp(Timestamp.newBuilder().setSeconds(now.getEpochSecond()).setNanos(now.getNano()))
          .build());
    }
    return builder.build();
  }
}
