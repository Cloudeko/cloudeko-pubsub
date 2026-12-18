package dev.cloudeko.pubsub.api;

import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.util.regex.Pattern;

/**
 * The name of a topic or a subscription in a request: 1 to 255 letters, digits, {@code .}, {@code _}, {@code -} and
 * {@code /}, starting with a letter or a digit.
 *
 * @param field the field of the request that holds the name, such as {@code topic}
 * @param name the name
 * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the name is not valid
 */
public record ResourceName(String field, String name) {

  private static final Pattern PATTERN = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._/-]{0,254}");

  public ResourceName {
    if (name.isEmpty()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field '" + field + "' must not be empty.");
    }
    if (!PATTERN.matcher(name).matches()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field '" + field + "' must be 1 to 255 letters, digits,"
          + " '.', '_', '-' and '/', starting with a letter or a digit, not '" + name + "'.");
    }
  }
}
