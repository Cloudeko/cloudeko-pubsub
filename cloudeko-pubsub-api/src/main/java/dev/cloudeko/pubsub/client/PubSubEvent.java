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
 * A CloudEvent. The service fills in a published event's id, source and time when they are not set. An attribute that
 * has no field here is in {@link #getAttributes()}, as text.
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
   * @return the id, or {@code null} when it is not set
   */
  public String getId() {
    return id;
  }

  /**
   * Set the id, unique within its source. The default is a random UUID.
   *
   * @param id the id
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setId(String id) {
    this.id = id;
    return this;
  }

  /**
   * @return the source, or {@code null} when it is not set
   */
  public String getSource() {
    return source;
  }

  /**
   * Set the source, a URI reference such as {@code /orders}. The default is {@code /brokers/<BROKER>/topics/<TOPIC>}.
   *
   * @param source the source
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setSource(String source) {
    this.source = source;
    return this;
  }

  /**
   * @return the type, or {@code null} when it is not set
   */
  public String getType() {
    return type;
  }

  /**
   * Set the type, such as {@code com.example.order.created}. Publishing requires it.
   *
   * @param type the type
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setType(String type) {
    this.type = type;
    return this;
  }

  /**
   * @return the subject, or {@code null} when it is not set
   */
  public String getSubject() {
    return subject;
  }

  /**
   * Set the subject within the source, such as an order's id.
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
   * Set when the event happened. The default is the time the service takes it.
   *
   * @param time the time
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setTime(Instant time) {
    this.time = time;
    return this;
  }

  /**
   * @return the data's media type, or {@code null} when it is not set
   */
  public String getDataContentType() {
    return dataContentType;
  }

  /**
   * Set the data's media type, such as {@code application/json}.
   *
   * @param dataContentType the media type
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setDataContentType(String dataContentType) {
    this.dataContentType = dataContentType;
    return this;
  }

  /**
   * @return the data, or {@code null} when there is none
   */
  public Buffer getData() {
    return data;
  }

  /**
   * Set the data. The whole event is at most 1 MiB.
   *
   * @param data the data
   * @return a reference to this, so the API can be used fluently
   */
  public PubSubEvent setData(Buffer data) {
    this.data = data;
    return this;
  }

  /**
   * @return the attributes that have no field here, as text
   */
  public Map<String, String> getAttributes() {
    return attributes;
  }

  /**
   * Set the attributes that have no field here. A name is 1 to 20 lower-case letters and digits, and is not a field's
   * name, such as {@code time}.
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
   * Add an attribute that has no field here.
   *
   * @param name 1 to 20 lower-case letters and digits, and not a field's name
   * @param text the value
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
   * @return the event as JSON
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
