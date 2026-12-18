package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.DataObject;
import io.vertx.codegen.json.annotations.JsonGen;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.json.JsonObject;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * A CloudEvent. The service sets the id, the source and the time of an event that it publishes when they are not
 * set. An attribute that is not a field of the class is in {@link #getAttributes()}, as text.
 */
@DataObject
@JsonGen(publicConverter = false)
public class PubSubEvent {

  private static final Set<String> FIELD_ATTRIBUTES = Set.of("id", "source", "specversion", "type", "subject",
      "time", "datacontenttype", "data");

  private String id;
  private String source;
  private String type;
  private String subject;
  private Instant time;
  private String dataContentType;
  private Buffer data;
  private Map<String, String> attributes = new LinkedHashMap<>();

  public PubSubEvent() {
  }

  public PubSubEvent(PubSubEvent event) {
    id = event.id;
    source = event.source;
    type = event.type;
    subject = event.subject;
    time = event.time;
    dataContentType = event.dataContentType;
    data = event.data == null ? null : event.data.copy();
    attributes = new LinkedHashMap<>(event.attributes);
  }

  public PubSubEvent(JsonObject json) {
    this();
    PubSubEventConverter.fromJson(json, this);
  }

  /**
   * @return the id of the event, or {@code null} when it is not set
   */
  public String getId() {
    return id;
  }

  /**
   * Set the id of the event, which its source makes unique. When it is not set, the service sets a random UUID.
   *
   * @param id the id
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setId(String id) {
    this.id = id;
    return this;
  }

  /**
   * @return the source of the event, or {@code null} when it is not set
   */
  public String getSource() {
    return source;
  }

  /**
   * Set the source of the event, a URI reference such as {@code /orders}. When it is not set, the service sets
   * {@code /brokers/<BROKER>/topics/<TOPIC>}.
   *
   * @param source the source
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setSource(String source) {
    this.source = source;
    return this;
  }

  /**
   * @return the type of the event, or {@code null} when it is not set
   */
  public String getType() {
    return type;
  }

  /**
   * Set the type of the event, such as {@code com.example.order.created}. It is required to publish the event.
   *
   * @param type the type
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setType(String type) {
    this.type = type;
    return this;
  }

  /**
   * @return the subject of the event, or {@code null} when it is not set
   */
  public String getSubject() {
    return subject;
  }

  /**
   * Set the subject of the event in the context of its source, such as the id of an order.
   *
   * @param subject the subject
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setSubject(String subject) {
    this.subject = subject;
    return this;
  }

  /**
   * @return when the event happened, or {@code null} when it is not set
   */
  public Instant getTime() {
    return time;
  }

  /**
   * Set when the event happened. When it is not set, the service sets the time it takes the event.
   *
   * @param time the time
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setTime(Instant time) {
    this.time = time;
    return this;
  }

  /**
   * @return the media type of the data, or {@code null} when it is not set
   */
  public String getDataContentType() {
    return dataContentType;
  }

  /**
   * Set the media type of the data, such as {@code application/json}.
   *
   * @param dataContentType the media type
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setDataContentType(String dataContentType) {
    this.dataContentType = dataContentType;
    return this;
  }

  /**
   * @return the data of the event, or {@code null} when it has none
   */
  public Buffer getData() {
    return data;
  }

  /**
   * Set the data of the event. The whole event is at most 1 MiB.
   *
   * @param data the data
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setData(Buffer data) {
    this.data = data;
    return this;
  }

  /**
   * @return the attributes of the event that are not fields of this class, as text
   */
  public Map<String, String> getAttributes() {
    return attributes;
  }

  /**
   * Set the attributes of the event that are not fields of this class. A name is 1 to 20 lower-case letters and
   * digits, and is not the name of a field, such as {@code time}.
   *
   * @param attributes the attributes
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setAttributes(Map<String, String> attributes) {
    this.attributes = new LinkedHashMap<>();
    attributes.forEach(this::addAttribute);
    return this;
  }

  /**
   * Add an attribute that is not a field of this class.
   *
   * @param name the name: 1 to 20 lower-case letters and digits, and not the name of a field
   * @param text the text of the attribute
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent addAttribute(String name, String text) {
    if (FIELD_ATTRIBUTES.contains(name)) {
      throw new IllegalArgumentException("Attribute '" + name + "' is a field of the event: set it with its setter.");
    }
    attributes.put(name, text);
    return this;
  }

  /**
   * @return a JSON representation of the event
   */
  public JsonObject toJson() {
    JsonObject json = new JsonObject();
    PubSubEventConverter.toJson(this, json);
    return json;
  }

  @Override
  public String toString() {
    return toJson().encode();
  }
}
