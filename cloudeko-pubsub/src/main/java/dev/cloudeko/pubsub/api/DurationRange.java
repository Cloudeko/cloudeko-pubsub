package dev.cloudeko.pubsub.api;

import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;

/**
 * The range of a duration field of a request, and what it is when the request leaves it unset.
 *
 * @param field the field, such as {@code acknowledge_deadline}
 * @param minimum the shortest duration
 * @param maximum the longest duration
 * @param defaultDuration the duration when the field is unset
 */
public record DurationRange(String field, Duration minimum, Duration maximum, Duration defaultDuration) {

  /**
   * Returns the duration of the field, or the duration for an unset field.
   *
   * @param isSet whether the request sets the field
   * @param protobufDuration the duration in the request
   * @return the duration
   * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the duration is out of range
   */
  public Duration toDuration(boolean isSet, com.google.protobuf.Duration protobufDuration) {
    if (!isSet) {
      return defaultDuration;
    }
    Duration duration = Duration.ofSeconds(protobufDuration.getSeconds(), protobufDuration.getNanos());
    if (duration.compareTo(minimum) < 0 || duration.compareTo(maximum) > 0) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field '" + field + "' must be " + minimum.toMillis()
          + " ms to " + maximum.toMillis() + " ms, not " + duration.toMillis() + " ms.");
    }
    return duration;
  }

  /**
   * Returns the protobuf form of the duration of the field, or of the duration for an unset field.
   *
   * @param isSet whether the request sets the field
   * @param protobufDuration the duration in the request
   * @return the duration
   * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the duration is out of range
   */
  public com.google.protobuf.Duration toProtobuf(boolean isSet, com.google.protobuf.Duration protobufDuration) {
    Duration duration = toDuration(isSet, protobufDuration);
    return com.google.protobuf.Duration.newBuilder().setSeconds(duration.getSeconds()).setNanos(duration.getNano())
        .build();
  }
}
