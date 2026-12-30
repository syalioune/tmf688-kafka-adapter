# Bruno and Postman

The repository has the same collection of ready-made requests for two API clients:

- [Bruno](https://www.usebruno.com/): `collections/bruno`
- [Postman](https://www.postman.com/): `collections/postman`

They need the demo stack of [Getting started](getting-started.md).

## Open the collection

With Bruno:

1. Choose **Open collection** and select the folder `collections/bruno`.
2. Select the environment **Demo stack**.

With Postman:

1. Choose **Import** and select the three files of `collections/postman`.
2. Select the environment **Demo stack**.

If the stack runs with `docker-compose.no-auth.yml`, select **Demo stack without authentication** instead.

## Send the requests

The folders are in the order of a complete scenario:

1. **Topics:** create a topic and read it.
2. **Subscriptions:** register the echo listener. Wait until its status is `RUNNING` before you publish.
3. **Events:** publish, retry with an [idempotency key](idempotency.md), and read back.
4. **Topic notifications:** listen to topic creations and deletions.
5. **Clean up:** delete everything that was created.

The ids of the created resources are kept in variables, so each request works on the topic, subscription and event
created last. You can also run the whole collection at once: every request checks its answer.

To see what was delivered:

```bash
docker compose -f deploy/docker-compose.yml logs -f listener
```

## Use another adapter

Copy an environment and change its variables:

| Variable | Meaning |
|---|---|
| `apiUrl` | API base URL, ending with `/tmf-api/event/v4` |
| `callbackUrl` | listener that receives the events, as seen from Kafka Connect |
| `tokenUrl` | token endpoint of the identity provider; blank without authentication |
| `clientId`, `clientSecret` | client allowed to use the client credentials grant |

The access token is requested and renewed automatically. The secrets in the repository are those of the demo realm:
do not commit your own.

## Command line

```bash
(cd collections/bruno && npx @usebruno/cli@4.4.0 run -r --env "Demo stack")

npx newman@6.2.3 run collections/postman/tmf688.postman_collection.json \
  -e collections/postman/demo.postman_environment.json
```

CI runs both against the demo stack.
