package dev.cloudeko.pubsub.client.impl;

import static org.assertj.core.api.Assertions.assertThat;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import dev.cloudeko.pubsub.api.v1.AttributeValue;
import dev.cloudeko.pubsub.api.v1.Event;
import dev.cloudeko.pubsub.client.PubSubEvent;
import io.vertx.core.buffer.Buffer;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

class EventTest {

  @Test
  void sendsAndReadsBackEveryFieldOfAnEvent() {
    PubSubEvent event = new PubSubEvent().setId("order-1").setSource("/orders").setType("com.example.order.created")
        .setSubject("order 1").setTime(Instant.parse("2026-12-18T10:00:00.123Z")).setDataContentType("text/plain")
        .setData(Buffer.buffer("first")).addAttribute("tenant", "acme");

    PubSubEvent copy = new IncomingEvent(new OutgoingEvent(event).toEvent()).toPubSubEvent();

    assertThat(copy.toJson()).isEqualTo(event.toJson());
  }

  @Test
  void sendsTheFieldsAsCloudEventAttributes() {
    Event protobufEvent = new OutgoingEvent(new PubSubEvent().setType("t").setSubject("s").setTime(Instant.ofEpochSecond(
        5)).setDataContentType("application/json")).toEvent();

    assertThat(protobufEvent.getAttributesMap()).containsOnlyKeys("subject", "time", "datacontenttype");
    assertThat(protobufEvent.getAttributesMap().get("time").getCeTimestamp().getSeconds()).isEqualTo(5);
    assertThat(protobufEvent.getDataCase()).isEqualTo(Event.DataCase.DATA_NOT_SET);
  }

  @Test
  void leavesAnEventWithoutIdAndSourceToTheService() {
    Event protobufEvent = new OutgoingEvent(new PubSubEvent().setType("t")).toEvent();

    assertThat(protobufEvent.getId()).isEmpty();
    assertThat(protobufEvent.getSource()).isEmpty();
  }

  @Test
  void readsEveryKindOfAttributeAsText() {
    Event protobufEvent = Event.newBuilder().setType("t").putAllAttributes(Map.of(
        "flag", AttributeValue.newBuilder().setCeBoolean(true).build(),
        "count", AttributeValue.newBuilder().setCeInteger(42).build(),
        "bytes", AttributeValue.newBuilder().setCeBytes(ByteString.copyFromUtf8("hi")).build(),
        "link", AttributeValue.newBuilder().setCeUri("https://example.com/a").build(),
        "ref", AttributeValue.newBuilder().setCeUriRef("/a").build(),
        "seen", AttributeValue.newBuilder().setCeTimestamp(Timestamp.newBuilder().setSeconds(5)).build())).build();

    PubSubEvent event = new IncomingEvent(protobufEvent).toPubSubEvent();

    assertThat(event.getAttributes()).containsOnly(Map.entry("flag", "true"), Map.entry("count", "42"), Map.entry(
        "bytes", "aGk="), Map.entry("link", "https://example.com/a"), Map.entry("ref", "/a"),
        Map.entry("seen",
            "1970-01-01T00:00:05Z"));
  }

  @Test
  void readsTextAndProtobufDataAsBytes() {
    assertThat(new IncomingEvent(Event.newBuilder().setTextData("first").build()).toPubSubEvent().getData())
        .isEqualTo(Buffer.buffer("first"));
    Any protobufData = Any.newBuilder().setTypeUrl("type.googleapis.com/x").setValue(ByteString.copyFromUtf8("v")).build();
    assertThat(new IncomingEvent(Event.newBuilder().setProtoData(protobufData).build()).toPubSubEvent().getData()).isEqualTo(
        Buffer.buffer(protobufData.toByteArray()));
  }

  @Test
  void readsATimeSentAsText() {
    Event protobufEvent = Event.newBuilder().putAttributes("time", AttributeValue.newBuilder().setCeString(
        "2026-12-18T10:00:00Z").build()).build();

    assertThat(new IncomingEvent(protobufEvent).toPubSubEvent().getTime()).isEqualTo(Instant.parse("2026-12-18T10:00:00Z"));
  }
}
