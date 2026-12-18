module dev.cloudeko.pubsub.api {

  requires transitive com.google.protobuf;
  requires io.vertx.auth.common;
  requires transitive io.vertx.core;
  requires transitive io.vertx.grpc.client;
  requires transitive io.vertx.grpc.common;
  requires proto.google.common.protos;
  requires static io.vertx.grpc.server;
  requires static io.vertx.grpc.transcoding;
  requires static io.vertx.codegen.api;
  requires static io.vertx.codegen.json;

  exports dev.cloudeko.pubsub.api.v1;
  exports dev.cloudeko.pubsub.client;
}
