package dev.cloudeko.pubsub.impl;

import com.google.protobuf.Empty;
import dev.cloudeko.pubsub.api.v1.AcknowledgeRequest;
import dev.cloudeko.pubsub.broker.internal.ServiceBroker;
import io.vertx.core.Future;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.server.GrpcServerRequest;
import io.vertx.grpc.server.GrpcServerResponse;
import io.vertx.grpc.server.StatusException;
import java.time.Duration;
import java.util.List;

final class AcknowledgeHandler extends PubSubHandler<AcknowledgeRequest, Empty> {

  @Override
  public void handle(GrpcServerRequest<AcknowledgeRequest, Empty> request) {
    ServiceBroker broker = getConnection().getBroker();
    request.handler(acknowledgeRequest -> acknowledge(broker, acknowledgeRequest, request.response()));
  }

  private void acknowledge(ServiceBroker broker, AcknowledgeRequest request,
      GrpcServerResponse<AcknowledgeRequest, Empty> response) {
    checkName("name", request.getName());
    if (request.getAcknowledgeIdsList().isEmpty()) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'acknowledge_ids' must not be empty.");
    }
    if (request.getAcknowledgeIdsList().contains("")) {
      throw new StatusException(GrpcStatus.INVALID_ARGUMENT, "Field 'acknowledge_ids' must not hold an empty id.");
    }
    List<String> acknowledgeIds = request.getAcknowledgeIdsList().stream().distinct().toList();
    Future<Void> change = request.hasDeadline()
        ? broker.setDeadline(request.getName(), acknowledgeIds, checkDuration("deadline", request.getDeadline(),
            Duration.ZERO, MAXIMUM_ACKNOWLEDGE_DEADLINE))
        : broker.acknowledge(request.getName(), acknowledgeIds);
    change.map(Empty.getDefaultInstance())
        .onSuccess(response::end)
        .onFailure(failure -> fail(response, failure));
  }
}
