package dev.cloudeko.pubsub.impl;

import dev.cloudeko.pubsub.api.v1.PubSubServiceGrpcService;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpHeaders;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.HttpServerRequest;
import io.vertx.core.json.JsonObject;
import io.vertx.ext.auth.User;
import io.vertx.ext.auth.authentication.AuthenticationProvider;
import io.vertx.ext.auth.authentication.CredentialValidationException;
import io.vertx.ext.auth.authentication.TokenCredentials;
import io.vertx.grpc.common.GrpcStatus;

/**
 * Authenticates the caller of each call but {@code Connect} by the bearer token of its {@code Authorization} header,
 * puts the {@link User} in the context of the request, and passes the call on. The scheme {@code Bearer} matches in
 * any case. A call that is not authenticated gets the status {@code UNAUTHENTICATED} and why: over gRPC as
 * {@code grpc-status} 16, and over HTTP/JSON as {@code 401} with the body {@code {"code":16,"message":...}}. The
 * provider answers at once, so the call is passed on before its body arrives.
 */
final class AuthenticationHandler implements Handler<HttpServerRequest> {

  private static final String SCHEME = "Bearer";
  private static final String GRPC_CONTENT_TYPE = "application/grpc";

  private final AuthenticationProvider authentication;
  private final Handler<HttpServerRequest> next;

  AuthenticationHandler(AuthenticationProvider authentication, Handler<HttpServerRequest> next) {
    this.authentication = authentication;
    this.next = next;
  }

  @Override
  public void handle(HttpServerRequest request) {
    if (isConnect(request)) {
      next.handle(request);
      return;
    }
    readCredentials(request)
        .compose(authentication::authenticate)
        .onSuccess(user -> pass(request, user))
        .onFailure(failure -> refuse(request, failure.getMessage()));
  }

  private void pass(HttpServerRequest request, User user) {
    Vertx.currentContext().putLocal(UserLocal.KEY, user);
    next.handle(request);
  }

  private boolean isConnect(HttpServerRequest request) {
    String path = request.path();
    boolean isGrpcConnect = path.equals("/" + PubSubServiceGrpcService.Connect.fullMethodName());
    boolean isHttpConnect = request.method() == HttpMethod.POST
        && path.equals(PubSubServiceGrpcService.Connect.options().getPath());
    return isGrpcConnect || isHttpConnect;
  }

  private Future<TokenCredentials> readCredentials(HttpServerRequest request) {
    String authorization = request.getHeader(HttpHeaders.AUTHORIZATION);
    if (authorization == null) {
      return Future.failedFuture(new CredentialValidationException("The call has no header 'Authorization: Bearer"
          + " <TOKEN>'."));
    }
    int space = authorization.indexOf(' ');
    String token = space < 0 ? "" : authorization.substring(space + 1).strip();
    if (space < 0 || !authorization.substring(0, space).equalsIgnoreCase(SCHEME) || token.isEmpty()) {
      return Future.failedFuture(new CredentialValidationException("The header 'Authorization' of the call is not"
          + " 'Bearer <TOKEN>'."));
    }
    return Future.succeededFuture(new TokenCredentials(token));
  }

  private void refuse(HttpServerRequest request, String message) {
    String contentType = request.getHeader(HttpHeaders.CONTENT_TYPE);
    if (contentType != null && contentType.startsWith(GRPC_CONTENT_TYPE)) {
      request.response()
          .putHeader(HttpHeaders.CONTENT_TYPE, contentType)
          .putHeader("grpc-status", Integer.toString(GrpcStatus.UNAUTHENTICATED.code))
          .putHeader("grpc-message", message)
          .end();
      return;
    }
    request.response()
        .setStatusCode(401)
        .putHeader(HttpHeaders.CONTENT_TYPE, "application/json")
        .putHeader("WWW-Authenticate", SCHEME)
        .end(new JsonObject().put("code", GrpcStatus.UNAUTHENTICATED.code).put("message", message).encode());
  }
}
