package dev.cloudeko.pubsub.client.impl;

import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.client.PubSubEvent;

/**
 * A {@link PubSubEvent} to publish.
 *
 * @param event the event
 */
record OutgoingEvent(PubSubEvent event) {

  /**
   * Returns the CloudEvent of the event: its subject, time and media type as the attributes {@code subject},
   * {@code time} and {@code datacontenttype}, its other attributes as text, and its data as bytes.
   *
   * @return the CloudEvent
   */
  Event toEvent() {
    Event.Builder message = Event.newBuilder();
    if (event.getId() != null) {
      message.setId(event.getId());
    }
    if (event.getSource() != null) {
      message.setSource(event.getSource());
    }
    if (event.getType() != null) {
      message.setType(event.getType());
    }
    event.getAttributes().forEach((name, text) -> message.putAttributes(name, AttributeValue.newBuilder()
        .setCeString(text).build()));
    if (event.getSubject() != null) {
      message.putAttributes("subject", AttributeValue.newBuilder().setCeString(event.getSubject()).build());
    }
    if (event.getTime() != null) {
      message.putAttributes("time", AttributeValue.newBuilder().setCeTimestamp(Timestamp.newBuilder().setSeconds(event
          .getTime().getEpochSecond()).setNanos(event.getTime().getNano())).build());
    }
    if (event.getDataContentType() != null) {
      message.putAttributes("datacontenttype", AttributeValue.newBuilder().setCeString(event.getDataContentType())
          .build());
    }
    if (event.getData() != null) {
      message.setBinaryData(ByteString.copyFrom(event.getData().getBytes()));
    }
    return message.build();
  }
}
