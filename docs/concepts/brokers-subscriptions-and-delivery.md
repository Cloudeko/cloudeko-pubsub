# Brokers, subscriptions and delivery

## Connections and brokers

A program connects to one broker with `Connect`, and names the broker's backend: the service's memory, or
a SQL database with its URL and credentials. The service answers with a token, which every other call sends in
`Authorization: Bearer <TOKEN>`. The token names the broker, so no other call names it.

A broker is a namespace in its backend. The broker `main` is the rows of `main` in a SQL database, or the maps of
`main` in memory. A program that connects again finds its subscriptions and the events that wait for them.

The service keeps the credentials only in memory, in the backend that uses them. Every `Connect` with the same
driver, URL, username and password shares one backend: one pool of at most 8 database connections, or 1 for SQLite. A backend closes
when its last connection ends.

A connection ends after its idle timeout without a call, unless one of its streams is open. Restarting the service
ends every connection. A call with an ended connection's token fails with `UNAUTHENTICATED`, before it does
anything, so the program connects again and repeats it.

## Topics and subscriptions

A program publishes an event to a topic. Each subscription that the topic has at that moment gets the event. A topic with
no subscription takes the event and keeps nothing. A subscription gets only the events published after it is
created, so create it before the first event that it must not miss.

## Delivery

`Pull` opens a stream on a subscription, which gets its events, each as a delivery with an acknowledge id and the
attempt's number. A subscription's open streams share its events: each delivery goes to one of them. With no stream open, the events
wait: on a `sql` broker until a stream opens, on a `memory` broker until the service stops. An event is delivered
at least once, in no particular order. A stream holds at most 10 deliveries that wait for an acknowledgment.

The program answers each delivery within the subscription's `acknowledge_deadline`, by its acknowledge id:

| `Acknowledge`              | What happens                                                                         |
| -------------------------- | ------------------------------------------------------------------------------------ |
| Without a `deadline`       | The delivery is done: the service forgets it                                         |
| With a `deadline` above 0  | The delivery waits for its acknowledgment until now plus the deadline, up to 600 s   |
| With a `deadline` of 0     | The event is sent again, as when its deadline passes                                 |

`Acknowledge` takes several acknowledge ids. It checks every id first, and changes no delivery when one is unknown,
acknowledged already, or past its deadline. An id that a call names twice counts once.

A delivery with no acknowledgment within its deadline, or whose stream closes first, is sent again after
`minimum_backoff`, doubling with each send up to `maximum_backoff`. After `maximum_attempts` sends, the event moves
to the dead letter topic instead, with the attribute `deadlettersource`, the topic it came from. A subscription with no dead letter topic sends the event until it is acknowledged.
