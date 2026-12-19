package dev.cloudeko.pubsub.client;

import io.vertx.codegen.annotations.DataObject;
import io.vertx.codegen.json.annotations.JsonGen;
import io.vertx.core.json.JsonObject;

/**
 * A subscription's name and topic, both required, and its delivery rules. A rule that is not set takes the service's
 * default: an acknowledgment deadline of 60 s, a retry after 10 s doubling to 600 s, and no dead letter topic. Set the
 * dead letter topic and the maximum attempts together.
 */
@DataObject
@JsonGen(publicConverter = false)
public class SubscriptionOptions {

  private String name;
  private String topic;
  private long acknowledgeDeadline;
  private long minimumBackoff = -1;
  private long maximumBackoff = -1;
  private String deadLetterTopic;
  private int maximumAttempts;

  public SubscriptionOptions() {
  }

  public SubscriptionOptions(SubscriptionOptions options) {
    name = options.name;
    topic = options.topic;
    acknowledgeDeadline = options.acknowledgeDeadline;
    minimumBackoff = options.minimumBackoff;
    maximumBackoff = options.maximumBackoff;
    deadLetterTopic = options.deadLetterTopic;
    maximumAttempts = options.maximumAttempts;
  }

  public SubscriptionOptions(JsonObject json) {
    this();
    SubscriptionOptionsConverter.fromJson(json, this);
  }

  /**
   * @return the name, or {@code null} when it is not set
   */
  public String getName() {
    return name;
  }

  /**
   * Set the name: 1 to 255 letters, digits, {@code .}, {@code _}, {@code -} and {@code /}, starting with a letter or a
   * digit.
   *
   * @param name the name
   * @return a reference to this, so the API can be used fluently
   */
  public SubscriptionOptions setName(String name) {
    if (name == null || name.isEmpty()) {
      throw new IllegalArgumentException("Field 'name' must not be empty.");
    }
    this.name = name;
    return this;
  }

  /**
   * @return the topic, or {@code null} when it is not set
   */
  public String getTopic() {
    return topic;
  }

  /**
   * Set the topic. The subscription gets the events published from the time it is created.
   *
   * @param topic the topic
   * @return a reference to this, so the API can be used fluently
   */
  public SubscriptionOptions setTopic(String topic) {
    if (topic == null || topic.isEmpty()) {
      throw new IllegalArgumentException("Field 'topic' must not be empty.");
    }
    this.topic = topic;
    return this;
  }

  /**
   * @return the acknowledgment deadline in milliseconds, or {@code 0} when it is not set
   */
  public long getAcknowledgeDeadline() {
    return acknowledgeDeadline;
  }

  /**
   * Set how long a stream has to acknowledge a delivery before it is retried: 1 s to 600 s.
   *
   * @param acknowledgeDeadline the time in milliseconds
   * @return a reference to this, so the API can be used fluently
   */
  public SubscriptionOptions setAcknowledgeDeadline(long acknowledgeDeadline) {
    if (acknowledgeDeadline <= 0) {
      throw new IllegalArgumentException(
          "Field 'acknowledgeDeadline' must be longer than 0 ms, not " + acknowledgeDeadline + " ms.");
    }
    this.acknowledgeDeadline = acknowledgeDeadline;
    return this;
  }

  /**
   * @return the wait before the first retry in milliseconds, or {@code -1} when it is not set
   */
  public long getMinimumBackoff() {
    return minimumBackoff;
  }

  /**
   * Set the wait before a delivery's first retry: 0 s to 600 s. Each later retry waits twice as long, up to the maximum
   * backoff.
   *
   * @param minimumBackoff the time in milliseconds
   * @return a reference to this, so the API can be used fluently
   */
  public SubscriptionOptions setMinimumBackoff(long minimumBackoff) {
    if (minimumBackoff < 0) {
      throw new IllegalArgumentException("Field 'minimumBackoff' must not be negative, not " + minimumBackoff
          + " ms.");
    }
    this.minimumBackoff = minimumBackoff;
    return this;
  }

  /**
   * @return the longest wait before a retry in milliseconds, or {@code -1} when it is not set
   */
  public long getMaximumBackoff() {
    return maximumBackoff;
  }

  /**
   * Set the longest wait before a retry: 0 s to 600 s, and not shorter than the minimum backoff.
   *
   * @param maximumBackoff the time in milliseconds
   * @return a reference to this, so the API can be used fluently
   */
  public SubscriptionOptions setMaximumBackoff(long maximumBackoff) {
    if (maximumBackoff < 0) {
      throw new IllegalArgumentException("Field 'maximumBackoff' must not be negative, not " + maximumBackoff
          + " ms.");
    }
    this.maximumBackoff = maximumBackoff;
    return this;
  }

  /**
   * @return the dead letter topic, or {@code null} when it is not set
   */
  public String getDeadLetterTopic() {
    return deadLetterTopic;
  }

  /**
   * Set the topic that gets an event after its last attempt without an acknowledgment. It is not the subscription's
   * topic. Without it, an event is sent until it is acknowledged.
   *
   * @param deadLetterTopic the topic
   * @return a reference to this, so the API can be used fluently
   */
  public SubscriptionOptions setDeadLetterTopic(String deadLetterTopic) {
    if (deadLetterTopic == null || deadLetterTopic.isEmpty()) {
      throw new IllegalArgumentException("Field 'deadLetterTopic' must not be empty.");
    }
    this.deadLetterTopic = deadLetterTopic;
    return this;
  }

  /**
   * @return the sends before the dead letter topic, or {@code 0} when it is not set
   */
  public int getMaximumAttempts() {
    return maximumAttempts;
  }

  /**
   * Set how many times an event is sent before it moves to the dead letter topic: 1 to 100.
   *
   * @param maximumAttempts the number of sends
   * @return a reference to this, so the API can be used fluently
   */
  public SubscriptionOptions setMaximumAttempts(int maximumAttempts) {
    if (maximumAttempts <= 0) {
      throw new IllegalArgumentException("Field 'maximumAttempts' must be at least 1, not " + maximumAttempts + ".");
    }
    this.maximumAttempts = maximumAttempts;
    return this;
  }

  /**
   * @return the options as JSON
   */
  public JsonObject toJson() {
    JsonObject json = new JsonObject();
    SubscriptionOptionsConverter.toJson(this, json);
    return json;
  }

  @Override
  public String toString() {
    return toJson().encode();
  }
}
