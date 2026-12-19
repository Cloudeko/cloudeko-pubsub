# Pub/sub service

The service serves the gRPC service `cloudeko.pubsub.v1.PubSubService`, defined in
[service.proto](../../proto/cloudeko/pubsub/v1/service.proto), and the same calls as HTTP/JSON at the paths in that
file. Any program that can connect to the socket can call it. Every call but `Connect` sends a
connection's token in `Authorization: Bearer <TOKEN>`, with the scheme `Bearer` in any case. A call that does not gets
`UNAUTHENTICATED` before it does anything: over gRPC as `grpc-status` 16, and over HTTP/JSON as `401` with the body
`{"code": 16, "message": "..."}`.

## Calls

| Call                 | HTTP                                          | What it does                                          |
| -------------------- | --------------------------------------------- | ----------------------------------------------------- |
| `GetStatus`          | `GET /v1/status`                              | Returns the version, and how many connections and backends are open |
| `Connect`            | `POST /v1/connections`                        | Connects to a broker, and returns the token and when it expires |
| `Disconnect`         | `POST /v1/connections:disconnect`             | Ends the token's connection and its streams. Answers `{}` |
| `Publish`            | `POST /v1/topics/{topic}:publish`             | Publishes an event, and returns its id                |
| `CreateSubscription` | `POST /v1/subscriptions/{name}`               | Creates a subscription, or returns the one with the same settings |
| `GetSubscription`    | `GET /v1/subscriptions/{name}`                | Returns a subscription, with its defaults filled in   |
| `ListSubscriptions`  | `GET /v1/subscriptions`                       | Lists the broker's subscriptions                      |
| `DeleteSubscription` | `DELETE /v1/subscriptions/{name}`             | Deletes a subscription and its waiting events, and ends its streams with `NOT_FOUND`. Answers `{}` |
| `Pull`               | `GET /v1/subscriptions/{name}:pull`           | Streams a subscription's deliveries                   |
| `Acknowledge`        | `POST /v1/subscriptions/{name}:acknowledge`   | Forgets deliveries, or gives them a new deadline, which sends them again for 0. Answers `{}` |

Over HTTP/JSON, `Pull` answers a JSON array of deliveries that grows until the stream ends, or one delivery per line
with `Accept: application/x-ndjson`, or server-sent events with `Accept: text/event-stream`. Every call sends
`Content-Type: application/json`.

A `Pull` that its caller cancels, or whose response cannot be written, ends its stream, and the stream's deliveries that
wait for an acknowledgment are sent again, as with a deadline of 0.

## Acknowledgments

| Field             | What it is                                                                            |
| ----------------- | ------------------------------------------------------------------------------------- |
| `name`            | The subscription                                                                      |
| `acknowledge_ids` | The `acknowledge_id` of each delivery, at least one. An id named twice counts once    |
| `deadline`        | Not set: the deliveries are done. Set: 0 s to 600 s from now, and 0 s sends them again |

`Acknowledge` checks every id before it changes a delivery. When one is unknown,
acknowledged already, or past its deadline, the call fails with `FAILED_PRECONDITION` naming the first such id, and
changes none.

## Connect

| Field          | What it is                                                                              |
| -------------- | --------------------------------------------------------------------------------------- |
| `broker`       | The broker's name: 1 to 63 lower-case letters, digits and `-`, starting with a letter |
| `memory`       | The backend is the service's memory. Its brokers end when the service stops             |
| `sql.url`      | The database: `postgresql://<HOST>[:<PORT>]/<DATABASE>`, `mariadb://...`, `sqlserver://...`, or `sqlite:<PATH>` in the data folder |
| `sql.username` | The database user. Required for every scheme but `sqlite:`, which takes none     |
| `sql.password` | The user's password. `sqlite:` takes none                                               |
| `idle_timeout` | How long the connection stays without a call: 10 s to 24 h. Default 15 min              |

The service creates its tables in the database at the first `Connect`, and updates them when a new version needs
it. The user needs the right to create tables.

## Subscriptions

| Field                          | Default | Range                                           |
| ------------------------------ | ------- | ----------------------------------------------- |
| `name`, `topic`                | None    | 1 to 255 letters, digits, `.`, `_`, `/` and `-`, starting with a letter or digit |
| `acknowledge_deadline`         | 60 s    | 1 s to 600 s                                    |
| `retry_policy.minimum_backoff` | 10 s    | 0 to 600 s                                      |
| `retry_policy.maximum_backoff` | 600 s   | `minimum_backoff` to 600 s                      |
| `dead_letter.topic`            | None    | A topic other than `topic`                      |
| `dead_letter.maximum_attempts` | None    | 1 to 100, set together with `dead_letter.topic` |

## Events

An event is a CloudEvent. `Publish` fills in an empty `id` with a UUID, an empty `source` with
`/brokers/<BROKER>/topics/<TOPIC>`, `spec_version` with `1.0`, and a missing `time` with the call's time.
`type` is required. Other attributes' names are 1 to 20 lower-case letters and digits, and are not `id`,
`source`, `specversion`, `type` or `data`.

## Errors

An error's message names the field, broker, database, subscription or acknowledge id in quotes. An error never
contains a password, and never the database's message: the service writes that to its log.

| Status                | When                                                                                       |
| --------------------- | ------------------------------------------------------------------------------------------ |
| `INVALID_ARGUMENT`    | A field is missing or out of its range, the service has no driver for the field, or `sql.url`'s scheme is not `postgresql`, `mariadb`, `sqlserver` or `sqlite` |
| `UNAUTHENTICATED`     | The call has no `Authorization: Bearer <TOKEN>`, or its connection ended                   |
| `PERMISSION_DENIED`   | The database refused `Connect`'s credentials                                               |
| `UNAVAILABLE`         | `Connect`'s database cannot be reached or used                                             |
| `NOT_FOUND`           | The subscription does not exist                                                            |
| `ALREADY_EXISTS`      | `CreateSubscription` names a subscription that exists with other settings                  |
| `FAILED_PRECONDITION` | `Acknowledge` names a delivery that is unknown, acknowledged, or past its deadline |
| `INTERNAL`            | The backend failed during a call, with the message `The backend failed.`                   |

## Limits

| Limit                                | Value                       |
| ------------------------------------ | --------------------------- |
| A published event                    | At most 1 MiB               |
| A call's message                     | At most 2 MiB               |
| A stream's deliveries waiting for acknowledgment | At most 10      |
| A backend's database connections     | At most 8                   |
| The socket's path, on Linux          | At most 106 bytes           |
