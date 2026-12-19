package dev.cloudeko.pubsub.client.impl;

import com.google.protobuf.Duration;
import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Delivery;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.client.PubSubDelivery;
import dev.cloudeko.pubsub.client.PubSubEvent;
import io.vertx.core.Future;
import io.vertx.core.buffer.Buffer;
import java.time.Instant;
import java.util.Base64;

final class PubSubDeliveryImpl implements PubSubDelivery {

  private final PubSubBrokerImpl broker;
  private final String subscription;
  private final Delivery delivery;
  private final PubSubEvent event;

  PubSubDeliveryImpl(PubSubBrokerImpl broker, String subscription, Delivery delivery) {
    this.broker = broker;
    this.subscription = subscription;
    this.delivery = delivery;
    this.event = toPubSubEvent(delivery.getEvent());
  }

  @Override
  public int getAttempt() {
    return delivery.getAttempt();
  }

  @Override
  public PubSubEvent getEvent() {
    return event;
  }

  @Override
  public Future<Void> acknowledge() {
    return broker.acknowledge(AcknowledgeRequest.newBuilder()
        .setName(subscription)
        .addAcknowledgeIds(delivery.getAcknowledgeId())
        .build());
  }

  @Override
  public Future<Void> acknowledgeWithin(long deadline) {
    if (deadline < 0) {
      return Future.failedFuture(new IllegalArgumentException("Field 'deadline' must be 0 ms or longer, not " + deadline
          + " ms."));
    }
    Duration wait = Duration.newBuilder()
        .setSeconds(deadline / 1000)
        .setNanos((int) (deadline % 1000) * 1_000_000)
        .build();
    return broker.acknowledge(AcknowledgeRequest.newBuilder()
        .setName(subscription)
        .addAcknowledgeIds(delivery.getAcknowledgeId())
        .setDeadline(wait)
        .build());
  }

  private PubSubEvent toPubSubEvent(Event event) {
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
