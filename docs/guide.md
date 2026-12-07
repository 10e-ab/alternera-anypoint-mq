An anypoint_mq step does one "operation": publish, consume, ack or nack,
against an Anypoint MQ broker's REST API. "broker_url"
(https://mq-<region>.anypoint.mulesoft.com/api/v1), "organization_id" and
"environment_id" are usually set once by a configuration step's plugins
key (plugins: {anypoint_mq: {...}}) and may hold {{VARS}}; "destination"
is the queue (or, for publish, a message exchange). "proxy_user_id" is a
granted proxy user: the calls go out as that user and carry the token of
the tenant's auth profile for the broker's host, an OAuth2 client
credentials profile whose token URL is <broker_url>/authorize. No profile
fails the step auth_failed.

publish sends "source" (the side's body when left out) as one message, with
"properties" ([{name, value}]), optional "message_id", "message_group_id"
and "delivery_delay_ms"; outputs message_id and status.

consume long-polls ("polling_time_ms" up to 20000, "batch_size" 1 to 10,
"lock_ttl_ms") and outputs "messages" (each {message_id, lock_id, body,
json when the body is JSON, properties, headers, delivery_count, created}),
"message" (the first) and "count". A queue consumer is best a message
trigger ("source": "anypoint_mq", "source_settings" {broker_url,
organization_id, environment_id, destination}, the token from the same
auth profile): its pipeline runs once per message, with the message as
the call input "message", and holds no consume or ack. Otherwise a
pipeline run by a continuous pipeline trigger: a consume step, a for_each over
{in: steps, id: <consume id>, output: messages} whose inline steps do the
work and end with an anypoint_mq ack step (message_id
"${input.item.message_id}", lock_id "${input.item.lock_id}"). An empty poll
ends the pipeline with nothing ("when_empty": "return", the default), which
the trigger counts as an empty run; "continue" goes on with count 0.
"ack": "immediate" acks on arrival instead (at most once); when the broker
refuses some acks the step goes on with the acked messages only, and fails
mq_failure only when it refused all. A message that is
not acked is delivered again when its lock runs out; nack releases it at
once. The trigger's timeout must cover the polling time plus the work.
