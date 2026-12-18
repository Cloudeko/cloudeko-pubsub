# Publish and subscribe with curl

The service serves every call as HTTP/JSON on its socket too, at the paths of
[service.proto](../../proto/cloudeko/pubsub/v1/service.proto).

1. Connect to a broker in memory, and keep the token:

   ```sh
   socket=/var/lib/cloudeko/pubsub/pubsub.sock
   token=$(curl -s --unix-socket "$socket" http://localhost/v1/connections \
     -H 'Content-Type: application/json' -d '{"broker": "main", "memory": {}}' | jq -r .token)
   ```

2. Create a subscription:

   ```sh
   curl -s --unix-socket "$socket" http://localhost/v1/subscriptions/billing \
     -H "Authorization: Bearer $token" -H 'Content-Type: application/json' -d '{"topic": "orders"}'
   ```

3. Stream its events, in another shell:

   ```sh
   curl -sN --unix-socket "$socket" http://localhost/v1/subscriptions/billing:stream \
     -H "Authorization: Bearer $token"
   ```

4. Publish an event:

   ```sh
   curl -s --unix-socket "$socket" http://localhost/v1/topics/orders:publish \
     -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
     -d '{"event": {"type": "com.example.order.created", "textData": "first"}}'
   ```

5. Accept the delivery, with the `deliveryId` that the stream printed:

   ```sh
   curl -s --unix-socket "$socket" http://localhost/v1/subscriptions/billing:acknowledge \
     -H "Authorization: Bearer $token" -H 'Content-Type: application/json' \
     -d '{"deliveryId": "<DELIVERY_ID>", "action": "ACCEPT"}'
   ```
