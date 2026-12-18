package dev.cloudeko.pubsub.client.impl;

import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.client.PubSubEvent;
import io.vertx.core.buffer.Buffer;
import java.time.Instant;
import java.util.Base64;

/**
 * A CloudEvent that a stream delivered.
 *
 * @param event the CloudEvent
 */
record IncomingEvent(Event event) {

  /**
   * Returns the {@link PubSubEvent} of the CloudEvent. An attribute that is not a field of {@link PubSubEvent} is
   * text: bytes in base64, and a time in ISO 8601. Text data is its UTF-8 bytes, and protobuf data the bytes of its
   * {@code google.protobuf.Any}.
   *
   * @return the event
   */
  PubSubEvent toPubSubEvent() {
    PubSubEvent pubSubEvent = new PubSubEvent()
        .setId(event.getId().isEmpty() ? null : event.getId())
        .setSource(event.getSource().isEmpty() ? null : event.getSource())
        .setType(event.getType().isEmpty() ? null : event.getType());
    event.getAttributesMap().forEach((name, attribute) -> {
      switch (name) {
        case "subject" -> pubSubEvent.setSubject(toText(attribute));
        case "time" -> pubSubEvent.setTime(attribute.hasCeTimestamp() ? Instant.ofEpochSecond(attribute.getCeTimestamp()
            .getSeconds(), attribute.getCeTimestamp().getNanos()) : Instant.parse(toText(attribute)));
        case "datacontenttype" -> pubSubEvent.setDataContentType(toText(attribute));
        default -> pubSubEvent.addAttribute(name, toText(attribute));
      }
    });
    return pubSubEvent.setData(switch (event.getDataCase()) {
      case BINARY_DATA -> Buffer.buffer(event.getBinaryData().toByteArray());
      case TEXT_DATA -> Buffer.buffer(event.getTextData());
      case PROTO_DATA -> Buffer.buffer(event.getProtoData().toByteArray());
      case DATA_NOT_SET -> null;
    });
  }

  private String toText(AttributeValue attribute) {
    return switch (attribute.getAttrCase()) {
      case CE_BOOLEAN -> Boolean.toString(attribute.getCeBoolean());
      case CE_INTEGER -> Integer.toString(attribute.getCeInteger());
      case CE_STRING -> attribute.getCeString();
      case CE_BYTES -> Base64.getEncoder().encodeToString(attribute.getCeBytes().toByteArray());
      case CE_URI -> attribute.getCeUri();
      case CE_URI_REF -> attribute.getCeUriRef();
      case CE_TIMESTAMP -> Instant.ofEpochSecond(attribute.getCeTimestamp().getSeconds(), attribute.getCeTimestamp()
          .getNanos()).toString();
      case ATTR_NOT_SET -> "";
    };
  }
}
