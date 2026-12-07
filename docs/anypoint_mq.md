---
title: Anypoint MQ
section: Pipeline plugins
order: 26
summary: Pipeline plugin that publishes messages to Anypoint MQ, and consumes, acknowledges and releases them; also the message source of a source trigger.
verified: "0.1.0"
---

An **Anypoint MQ** step talks to an Anypoint MQ broker through its REST
API. One step does one **Operation**:

| Operation | What it does |
|-----------|--------------|
| **Publish** (`publish`) | Sends one message to a queue or a message exchange. |
| **Consume** (`consume`) | Waits for messages on a queue (a long poll) and locks them for this consumer. |
| **Ack** (`ack`) | Acknowledges a consumed message: the queue deletes it. |
| **Nack** (`nack`) | Releases a consumed message's lock: the queue delivers it again. |

Publishing fits anywhere in a pipeline, on traffic or in a called
pipeline. Consuming is done by a pipeline that a
[pipeline trigger](pipeline-triggers.md) runs over and over, as the
[queue consumer](#consuming-a-queue) below shows. Add a step from
[**Pipelines**](app:/pipelines).

## The broker and its credentials

Every step names the broker:

- **Broker URL** (`broker_url`), the REST API of the broker's region,
  such as `https://mq-us-east-1.anypoint.mulesoft.com/api/v1`;
- **Organization id** (`organization_id`) and **Environment id**
  (`environment_id`) of the Anypoint business group and environment the
  destinations are in;
- **Queue or exchange** (`destination`), the destination's name.

The first three are usually the same for every step, so a
[Configuration step](pipelines.md#plugin-settings) sets them once
(**Add plugin** → Anypoint MQ), and a step that leaves them empty takes
them from it. Each may hold a
[tenant variable](pipelines.md#tenant-variables-and-secrets), `{{MQ_ORG}}`.
The destination, the message and lock ids, the message group and the
properties' values take `${…}` templates, never a secret: they go into
the call's URL or the message, which the broker keeps and hands to every
consumer.

The calls go out as the **Proxy user** (`proxy_user_id`): one of the
tenant's, active, with **Pipelines may act as this user** granted, as for
a [Request](plugin-request.md#the-call-goes-through-the-forward-side)
step. Each call is an exchange of its own, recorded under the step's
exchange. The step holds no credentials: each call carries the token of
the tenant's [auth profile](variables-and-auth-profiles.md#auth-profiles)
for the broker's host. Create one with:

- **Host Pattern**: the broker's host, `mq-us-east-1.anypoint.mulesoft.com`;
- **Grant Type**: **OAuth2 Client Credentials**;
- **Token URL**: the broker URL followed by `/authorize`;
- **Client ID** and **Client Secret**: those of the Anypoint MQ client
  app;
- **Client Auth Method**: **Send in request body**.

A token is fetched once and reused; a call answered `401` gets one more
try with a new token. With no profile for the broker's host, or no token,
nothing is sent and the step fails with `auth_failed`. One profile serves
one host, so the steps of a tenant use one client app per broker region.

## Publishing

A publish sends **Body** (`source`) as the message: the request's body in
Before or an Implementation, the response's in After, or any place of the
exchange. A value that is not text (a variable holding an object) is sent
as JSON.

| Field | Setting | |
|-------|---------|-|
| **Message id** | `message_id` | The message's id; a new UUID when left empty. A queue drops a second message with an id it has seen. |
| **Message group id** | `message_group_id` | The group a FIFO queue keeps in order. |
| **Delivery delay (ms)** | `delivery_delay_ms` | How long the queue holds the message before delivering it, up to 900000. |
| **Properties** | `properties` | Name and value pairs sent with the message; a value is a template. A `Content-Type` property is added from the body's content type when none is given. |

```yaml
- plugin: anypoint_mq
  configuration:
    operation: publish
    destination: orders
    proxy_user_id: "0192f0c4-…"
    properties:
      - name: source
        value: ${path.shop}
    targets:
      - output: message_id
        to:
          in: vars
          name: order_message
```

The step's **Message id** output is the id it sent.

## Consuming a queue

A consume asks the queue for up to **Batch size** (`batch_size`, 1 to
10, default 1) messages and waits up to **Polling time**
(`polling_time_ms`, up to 20000, default 10000) for the first one. The
broker locks each message it hands out for **Lock time**
(`lock_ttl_ms`, default 120000): no other consumer gets it until the
lock is acknowledged, released, or runs out, when the queue delivers it
again. Pick a lock time that covers the work on a batch.

Its outputs:

| Output | What it is |
|--------|------------|
| Messages (`messages`, the default) | The list of messages, each `{"message_id", "lock_id", "body", "json", "properties", "headers", "delivery_count", "created"}`; `json` is the body read as JSON, present only when the body is a JSON object or array; `body` is empty for a message that has none |
| First message (`message`) | The first of them |
| Count (`count`) | How many came |
| Status (`status`) | The broker's status |

**When no message comes** (`when_empty`) is **End the run**
(`return`, the default): the pipeline ends with nothing, which a trigger
counts as an empty run. **Go on** (`continue`) runs the next steps with
no messages.

**Acknowledge** (`ack`) is **With an Ack step** (`manual`, the default):
later steps acknowledge each message once its work is done, and one whose
work failed is delivered again. **On arrival** (`immediate`) acknowledges
every message as it arrives, before any work, so a message whose work
fails is lost. When the broker refuses some of those acknowledgements,
the step goes on with the messages it did acknowledge (they are already
gone from the queue) and leaves the refused ones out; those stay locked
until their lock time runs out, when the queue delivers them again. Only
when it refuses all of them does the step fail with `mq_failure`.

The pipeline that consumes runs from a **Continuous** trigger on the
[**Triggers**](app:/pipelines?pipelines_tab=triggers) tab, whose next
run starts as soon as the last one ends:

```yaml
name: orders consumer
before:
  - id: broker
    plugin: configuration
    configuration:
      plugins:
        anypoint_mq:
          broker_url: https://mq-us-east-1.anypoint.mulesoft.com/api/v1
          organization_id: "{{MQ_ORG}}"
          environment_id: "{{MQ_ENV}}"
  - id: poll
    plugin: anypoint_mq
    configuration:
      operation: consume
      destination: orders
      proxy_user_id: "0192f0c4-…"
      batch_size: 5
  - id: each
    type: for_each
    configuration:
      each:
        in: steps
        id: poll
        output: messages
      on_item_error: collect
    steps:
      - id: deliver
        plugin: request
        configuration:
          method: POST
          url: https://erp.example.com/orders
          proxy_user_id: "0192f0c4-…"
          source:
            in: input
            name: item
            path: json
      - id: done
        plugin: anypoint_mq
        configuration:
          operation: ack
          destination: orders
          proxy_user_id: "0192f0c4-…"
          message_id: ${input.item.message_id}
          lock_id: ${input.item.lock_id}
```

Each message goes to the For each's steps, and the Ack step runs only
when the work before it did not fail. A failed message is left locked
until its lock time runs out, then the queue delivers it again, and its
**delivery_count** grows; the queue's own dead-letter settings decide
when to stop. **On item error** `collect` keeps one bad message from
failing the run for the others. To hand a message back at once instead,
catch the failure with a [Try](pipelines.md#choice-and-try) and **Nack**
it there.

Set the trigger's **Timeout** above the polling time plus the work on a
batch, and turn **Record runs** off once the consumer works: an idle
consumer polls thousands of times a day. The poll is shortened to the
step's own time left, so a short timeout never cuts a poll off.

## As a trigger's source

A [source trigger](pipeline-triggers.md#source-triggers) can read an
Anypoint MQ queue itself: its source is `anypoint_mq`, and its source
settings name the queue:

| Setting | |
|---|---|
| `broker_url` | The broker's REST API, or a tenant variable that holds it. |
| `organization_id` | Often `{{MQ_ORG}}`. |
| `environment_id` | Often `{{MQ_ENV}}`. |
| `destination` | The queue. |

No Configuration step runs for a source, so each is set here. The token
comes from the tenant's auth profile for the broker's host, as for the
step ([The broker and its credentials](#the-broker-and-its-credentials)),
and the calls go out as the trigger's proxy user.

The trigger polls for as many messages as it has room for, at most ten,
waits up to 20 seconds for the first (less where the trigger's **Long
poll wait** says), and locks each; it keeps the lock alive while the
message waits for its run and while the run lasts, by lengthening the
lock's time to live, so a message whose consumer stopped comes back
soon. It runs the pipeline once per message, then
acknowledges a message the pipeline answered with a 2xx. Any other it
keeps locked for its retry time: the trigger sets the lock's time to
live to the wait, at most 12 hours, and the queue delivers the message
again when the lock runs out. A queue with a dead-letter queue and a
delivery limit moves one that keeps coming back there.

A message is acknowledged or released only where the broker's answer
says it was; one the answer does not name comes back when its lock runs
out.

Changing a lock's time to live (for a retry, and to keep a lock alive)
follows the broker API's description and has not been tried against a
live broker.

The trigger's calls to the broker are not recorded unless its **Record
the source's calls** says so
([Seeing the source's calls](pipeline-triggers.md#seeing-the-sources-calls)).
At **Polls with messages** a receive the broker answered with `204` or an
empty list is left out, and every other call is recorded: receives that
brought messages, acknowledgements and lock changes. At **Every call** the
empty polls are recorded too. A recorded call's `Authorization` is masked,
as a step's is.

## Acknowledging and releasing

An **Ack** or **Nack** step names the message by **Message id**
(`message_id`) and **Lock id** (`lock_id`), which a For each over a
consume's messages reads as `${input.item.message_id}` and
`${input.item.lock_id}`; the editor fills those in. An ack deletes the
message. A nack releases its lock, so the queue delivers it again at
once. When the lock has already run out the broker refuses either, and
the step fails with `mq_failure`.

## Errors

| Type | When |
|------|------|
| `auth_failed` | No auth profile for the broker's host, or its token could not be fetched. |
| `http_status` | The broker answered outside 2xx, such as 404 for a destination that does not exist; the message carries the start of its answer and the error the status. |
| `mq_failure` | The broker refused an ack, a nack or a message with `status: failure`, such as for a lock that ran out; for a consume that acknowledges on arrival, only when it refused every message. |
| `invalid_response` | The answer to a consume is not a list of messages, or holds an entry that is not one with an id and a lock. |
| `invalid_source` | A publish's body has no value or is not text. |
| `invalid_config` | The broker URL, organization or environment is not set, by the step or a Configuration step, or resolves to nothing. |
| `response_too_large` | A consume's answer was larger than the step reads, about 30 MiB, room for one of the broker's largest (10 MB) messages. Lower **Batch size**. |
| `connection`, `timeout`, `tls`, … | The call failed as a [Request](plugin-request.md#statuses-errors-and-retries) step's does. |

## In the preview

The step reaches outside the proxy. In the pipeline editor's preview it
sends nothing and says which call it would make; **Play** runs it for real
once and keeps its result for later previews. Playing a consume locks the
messages it receives, and playing an ack deletes one.
