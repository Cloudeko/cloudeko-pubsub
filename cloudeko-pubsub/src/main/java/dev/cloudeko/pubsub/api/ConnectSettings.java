package dev.cloudeko.pubsub.api;

import dev.cloudeko.pubsub.api.v1.ConnectRequest;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.util.regex.Pattern;

/**
 * The settings of a {@code Connect}, checked: the broker, the specification of its backend, and the idle timeout of the connection.
 *
 * @param broker the name of the broker: 1 to 63 lower-case letters, digits and {@code -}, starting with a letter
 * @param specification the specification of the backend
 * @param idleTimeout how long the connection lives without a call or an open stream
 * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the broker is not valid
 */
public record ConnectSettings(String broker, BackendSpecification specification, Duration idleTimeout) {

  private static final Pattern BROKER = Pattern.compile("[a-z][a-z0-9-]{0,62}");
  private static final DurationRange IDLE_TIMEOUT = new DurationRange("idle_timeout", Duration.ofSeconds(10),
      Duration.ofHours(24), Duration.ofMinutes(15));

  public ConnectSettings {
    if (!BROKER.matcher(broker).matches()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'broker' must be 1 to 63 lower-case letters,"
          + " digits and '-', starting with a letter, not '" + broker + "'.");
    }
  }

  /**
   * Checks a {@code Connect}.
   *
   * @param request the request
   * @throws StatusException {@code INVALID_ARGUMENT}, naming the field, when the request is not valid
   */
  public ConnectSettings(ConnectRequest request) {
    BackendSpecification specification = switch (request.getDriverCase()) {
      case MEMORY -> new BackendSpecification.Memory();
      case SQL -> new SqlDriverField(request.getSql()).toSpecification();
      case DRIVER_NOT_SET -> throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'driver' must be set:"
          + " 'memory' or 'sql'.");
    };
    Duration idleTimeout = IDLE_TIMEOUT.toDuration(request.hasIdleTimeout(), request.getIdleTimeout());
    this(request.getBroker(), specification, idleTimeout);
  }
}
