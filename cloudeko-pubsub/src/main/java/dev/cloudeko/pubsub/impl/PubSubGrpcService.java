package dev.cloudeko.pubsub.impl;

import com.google.protobuf.Descriptors;
import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcService;
import dev.cloudeko.pubsub.connection.impl.BackendReferenceImpl;
import dev.cloudeko.pubsub.connection.internal.BackendReference;
import dev.cloudeko.pubsub.connection.internal.Connection;
import dev.cloudeko.pubsub.driver.BackendSpecification;
import dev.cloudeko.pubsub.driver.Driver;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.ext.auth.User;
import io.vertx.ext.auth.authentication.AuthenticationProvider;
import io.vertx.ext.auth.authentication.CredentialValidationException;
import io.vertx.ext.auth.authentication.Credentials;
import io.vertx.ext.auth.authentication.TokenCredentials;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.ServiceName;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.Service;
import io.vertx.grpc.server.StatusException;
import io.vertx.grpc.transcoding.TranscodingServiceMethod;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

final class PubSubGrpcService implements Service, AuthenticationProvider {

  private final Vertx vertx;
  private final Path dataDirectory;
  private final Map<String, Driver> drivers;
  private final Map<BackendSpecification, BackendReference> backends = new HashMap<>();

  PubSubGrpcService(Vertx vertx, Path dataDirectory, Map<String, Driver> drivers) {
    this.vertx = vertx;
    this.dataDirectory = dataDirectory;
    this.drivers = drivers;
  }

  @Override
  public ServiceName name() {
    return PubSubServiceGrpcService.SERVICE_NAME;
  }

  @Override
  public Descriptors.ServiceDescriptor descriptor() {
    return PubSubServiceGrpcService.SERVICE_DESCRIPTOR;
  }

  /**
   * Returns the methods with an HTTP verb route, such as {@code :pull}, first. The server tries the routes of one path
   * in this order, and {@code /v1/subscriptions/{name}} would also match {@code billing:pull}.
   */
  @Override
  public List<ServiceMethod<?, ?>> methods() {
    List<ServiceMethod<?, ?>> methods = new ArrayList<>(PubSubServiceGrpcService.all());
    methods.sort(Comparator.comparing(method -> !(method instanceof TranscodingServiceMethod<?, ?> transcodingMethod
        && transcodingMethod.options().getPath().contains(":"))));
    return methods;
  }

  @Override
  @SuppressWarnings("unchecked")
  public <Request, Response> Handler<GrpcServerRequest<Request, Response>> handler(
      ServiceMethod<Request, Response> method) {
    Handler<?> handler = switch (method.methodName()) {
      case "GetStatus" -> new GetStatusHandler(this);
      case "Connect" -> new ConnectHandler(this);
      case "Disconnect" -> new DisconnectHandler();
      case "Publish" -> new PublishHandler();
      case "CreateSubscription" -> new CreateSubscriptionHandler();
      case "GetSubscription" -> new GetSubscriptionHandler();
      case "ListSubscriptions" -> new ListSubscriptionsHandler();
      case "DeleteSubscription" -> new DeleteSubscriptionHandler();
      case "Acknowledge" -> new AcknowledgeHandler();
      case "Pull" -> new PullHandler();
      default -> throw new IllegalArgumentException("The service has no method '" + method.methodName() + "'.");
    };
    return (Handler<GrpcServerRequest<Request, Response>>) handler;
  }

  @Override
  public Future<User> authenticate(Credentials credentials) {
    if (credentials instanceof TokenCredentials tokenCredentials) {
      for (BackendReference backend : backends.values()) {
        Optional<Connection> connection = backend.findConnection(tokenCredentials.getToken());
        if (connection.isPresent()) {
          connection.get().startIdleTimer();
          return Future.succeededFuture(connection.get());
        }
      }
    }
    return Future.failedFuture(new CredentialValidationException("The token of the call names no connection, so"
        + " connect again."));
  }

  @Override
  public Future<Void> close() {
    List<Future<Void>> closures = List.copyOf(backends.values()).stream().map(BackendReference::close).toList();
    return Future.join(closures).mapEmpty();
  }

  Future<Connection> connect(BackendSpecification specification, String broker, Duration idleTimeout) {
    Driver driver = drivers.get(specification.getDriverName());
    if (driver == null) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "The service has no driver '"
          + specification.getDriverName() + "'.");
    }
    BackendSpecification normal = driver.normalize(specification, dataDirectory);
    BackendReference backend = backends.computeIfAbsent(normal.toKey(), key -> open(driver, normal, key));
    return backend.connect(broker, idleTimeout);
  }

  int getConnectionCount() {
    return backends.values().stream().mapToInt(BackendReference::getConnectionCount).sum();
  }

  int getBackendCount() {
    return (int) backends.values().stream().filter(BackendReference::isOpen).count();
  }

  private BackendReference open(Driver driver, BackendSpecification specification, BackendSpecification key) {
    BackendReference backend = new BackendReferenceImpl(vertx, driver.connect(vertx, specification));
    backend.getEnd().onComplete(_ -> backends.remove(key, backend));
    return backend;
  }
}
