defmodule Alternera.Plugins.AnypointMq.Broker do
  @moduledoc """
  The calls an Anypoint MQ step makes to the broker's REST API, for
  `Alternera.Plugins.AnypointMq`. Every path is under
  `<broker_url>/organizations/<org>/environments/<env>/destinations/<destination>`:

    * publish: `PUT …/messages/<message id>`, a JSON body of `headers`
      (`messageId`, `messageGroupId`, `deliveryDelay`), `properties` and
      `body`, answered `201`;
    * consume: `GET …/messages?pollingTime=…&batchSize=…&lockTtl=…`,
      answered `200` with a JSON array of messages or `204` with none; with
      immediate acks, `DELETE …/messages` with `[{messageId, lockId}]`;
    * ack: `DELETE …/messages/<message id>` with `{"lockId": …}`;
    * nack: `DELETE …/messages/<message id>/locks/<lock id>`.

  An ack's or nack's answer carries `status`, `"successful"` or
  `"failure"`. An immediate consume goes on with the messages the batch
  ack did not refuse, since those are gone from the queue, and fails
  `mq_failure` only when it refused them all.

  Each call goes out through `Plugin.Provisional.Outbound` as the step's
  proxy user, with the `Authorization` the tenant's auth profile for its
  URL gives (`Plugin.Provisional.Credentials.for_call/3`), its recording
  redacted; a `401` drops that token and calls once more with a new one.
  The calls end `call_reserve_ms/1` before the step's own time, so a slow
  broker fails the step `timeout` with its call recorded rather than the
  runner stopping it.
  """

  require Logger

  alias Alternera.Plugin.Inputs
  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Provisional.Outbound
  alias Alternera.Plugin.Provisional.SavedOutput
  alias Alternera.Plugins.AnypointMq.Wire

  @call_reserve_ms 500
  # A consume's poll ends this long before the step's calls must: the
  # broker answers an empty poll when `pollingTime` is up, and the answer
  # has to come back in time.
  @poll_margin_ms 1_500

  @doc "`url` as a broker URL (`Wire.check_url/1`)."
  @spec check_url(String.t()) :: {:ok, String.t()} | {:error, String.t()}
  defdelegate check_url(url), to: Wire

  @doc "How long before the step's time is up its calls must be done."
  @spec call_reserve_ms(non_neg_integer()) :: non_neg_integer()
  def call_reserve_ms(time_left_ms), do: min(@call_reserve_ms, div(time_left_ms, 10))

  ## The preview

  @doc """
  What a preview says the step would do: the call, as whom and its
  fingerprint, with nothing sent. A setting that does not resolve is named
  in place of the call.
  """
  @spec would_call(Inputs.t(), map(), map()) :: map()
  def would_call(inputs, opts, context) do
    case build(inputs, opts, context, time_left(context)) do
      {:ok, call} ->
        %{
          would_call: "#{call.method} #{call.url}",
          operation: opts.operation,
          as_proxy_user_id: opts.proxy_user_id,
          fingerprint: fingerprint(call, opts),
          call: %{method: call.method, url: call.url}
        }

      {:error, _type, message} ->
        %{would_call: "(#{message})", operation: opts.operation, fingerprint: nil, call: nil}
    end
  end

  ## The real run

  @doc "Runs the step's operation: `call/3`'s result."
  @spec run(Inputs.t(), map(), map()) :: tuple()
  def run(inputs, opts, context) do
    left = time_left(context)
    deadline = System.monotonic_time(:millisecond) + left - call_reserve_ms(left)

    case build(inputs, opts, context, remaining(deadline)) do
      {:ok, call} ->
        call
        |> send_call(opts, context, deadline)
        |> settle(call, opts, context, deadline)

      {:error, type, message} ->
        {:error, type, message}
    end
  end

  defp settle({:ok, response, calls}, call, opts, context, deadline) do
    summary = summary(call, opts, calls, response.status)

    case outcome(opts.operation, response, call) do
      {:ok, outputs} ->
        finish(opts, outputs, summary, record(call, response, context), context, deadline, calls)

      {:error, type, message} ->
        {:error, type, message, failure(summary, response.status)}
    end
  end

  defp settle({:error, type, message, calls, status}, call, opts, _context, _deadline) do
    summary = summary(call, opts, calls, status)
    {:error, type, message, failure(summary, status)}
  end

  # A consume that brought nothing ends the pipeline with nothing, or goes
  # on with no messages; one that brought some acknowledges them first
  # when its acks are immediate.
  defp finish(%{operation: "consume"} = opts, %{"count" => 0}, summary, record, _ctx, _dl, _calls) do
    case opts.when_empty do
      :return ->
        {:return, nil, summary}

      :continue ->
        outputs = %{"messages" => [], "message" => nil, "count" => 0, "status" => summary.status}
        {:ok, [], summary, %{outputs: outputs, record: record}}
    end
  end

  defp finish(
         %{operation: "consume", ack: :immediate} = opts,
         outputs,
         summary,
         record,
         context,
         deadline,
         calls
       ) do
    ack = ack_all_call(summary, outputs["messages"])

    case send_call(ack, opts, context, deadline) do
      {:ok, response, more} ->
        summary =
          Map.merge(summary, %{calls: calls ++ more, outbound_us: outbound_us(calls ++ more)})

        response
        |> batch_outcome(outputs["messages"], summary.destination)
        |> settle_acks(outputs, summary, record, response.status)

      {:error, type, message, more, status} ->
        summary = %{summary | calls: calls ++ more}
        {:error, type, message, failure(summary, status)}
    end
  end

  defp finish(_opts, outputs, summary, record, _context, _deadline, _calls),
    do: {:ok, [], summary, %{outputs: outputs, record: record}}

  # A message the broker acked is gone from the queue, so the step goes on
  # with every one it acked, even when it refused some: failing would lose
  # those. A refused one stays locked until its lock lapses, then comes
  # again. Only a batch it acked none of fails the step.
  defp settle_acks({:ok, acked, []}, outputs, summary, record, _status),
    do: {:ok, [], Map.put(summary, :acked, length(acked)), %{outputs: outputs, record: record}}

  defp settle_acks({:ok, [], [first | _] = refused}, _outputs, summary, _record, status) do
    {:error, "mq_failure",
     "the broker refused all #{length(refused)} acks: #{first["statusMessage"] || "failure"}",
     failure(summary, status)}
  end

  defp settle_acks({:ok, acked, [first | _] = refused}, outputs, summary, record, _status) do
    Logger.warning(
      "Anypoint MQ step: the broker refused #{length(refused)} of #{length(refused) + length(acked)} " <>
        "acks of #{summary.destination} (#{first["statusMessage"] || "failure"}); " <>
        "the step goes on with the #{length(acked)} it acked, the rest come again"
    )

    summary = Map.merge(summary, %{acked: length(acked), ack_refused: length(refused)})
    {:ok, [], summary, %{outputs: consumed(acked, outputs["status"]), record: record}}
  end

  defp settle_acks({:error, type, message}, _outputs, summary, _record, status),
    do: {:error, type, message, failure(summary, status)}

  defp failure(summary, status) do
    extra = %{calls: summary.calls, outbound_us: summary.outbound_us}
    if is_integer(status), do: Map.put(extra, :status, status), else: extra
  end

  defp summary(call, opts, calls, status) do
    %{
      operation: opts.operation,
      destination: call.destination,
      base: call.base,
      status: status,
      calls: calls,
      outbound_us: outbound_us(calls),
      fingerprint: fingerprint(call, opts)
    }
  end

  defp outbound_us(calls), do: calls |> Enum.map(&Map.get(&1, :time_us, 0)) |> Enum.sum()

  ## Building a call

  # The call the step makes, resolved against the exchange: method, URL,
  # headers and body, and what the records show of it.
  defp build(inputs, opts, context, left_ms) do
    with {:ok, base} <- base(inputs, opts),
         {:ok, destination} <- segment(inputs, ["destination"], "destination") do
      path = "#{base}/destinations/#{Wire.encode(destination)}/messages"
      operation_call(opts.operation, inputs, opts, context, left_ms, base, path, destination)
    end
  end

  defp operation_call("publish", inputs, opts, context, _left, base, path, destination) do
    with {:ok, body, content_type} <- message_body(inputs, opts.source, context),
         {:ok, message_id, generated?} <- publish_id(inputs, opts) do
      headers =
        %{"messageId" => message_id}
        |> put_present(
          "messageGroupId",
          resolved(inputs, ["message_group_id"], opts.message_group_id)
        )
        |> put_present("deliveryDelay", opts.delivery_delay_ms)

      properties = properties(inputs, opts.properties, content_type)

      payload =
        Jason.encode!(%{"headers" => headers, "properties" => properties, "body" => body})

      {:ok,
       %{
         method: "PUT",
         url: "#{path}/#{Wire.encode(message_id)}",
         headers: [{"content-type", "application/json"}, {"accept", "application/json"}],
         body: payload,
         base: base,
         destination: destination,
         message_id: message_id,
         generated_id?: generated?,
         fingerprint_body:
           Jason.encode!(%{
             "headers" => if(generated?, do: Map.delete(headers, "messageId"), else: headers),
             "properties" => properties,
             "body" => body
           })
       }}
    end
  end

  defp operation_call("consume", _inputs, opts, _context, left, base, path, destination) do
    polling = opts.polling_time_ms |> min(max(left - @poll_margin_ms, 0))

    query =
      URI.encode_query(%{
        "pollingTime" => polling,
        "batchSize" => opts.batch_size,
        "lockTtl" => opts.lock_ttl_ms
      })

    {:ok,
     %{
       method: "GET",
       url: "#{path}?#{query}",
       headers: [{"accept", "application/json"}],
       body: nil,
       base: base,
       destination: destination,
       polling_time_ms: polling,
       cap: Wire.receive_cap(),
       fingerprint_url: "#{path}?batchSize=#{opts.batch_size}&lockTtl=#{opts.lock_ttl_ms}"
     }}
  end

  defp operation_call(operation, inputs, _opts, _context, _left, base, path, destination)
       when operation in ["ack", "nack"] do
    with {:ok, message_id} <- segment(inputs, ["message_id"], "message_id"),
         {:ok, lock_id} <- segment(inputs, ["lock_id"], "lock_id") do
      {url, body} =
        case operation do
          "ack" ->
            {"#{path}/#{Wire.encode(message_id)}", Jason.encode!(%{"lockId" => lock_id})}

          "nack" ->
            {"#{path}/#{Wire.encode(message_id)}/locks/#{Wire.encode(lock_id)}", nil}
        end

      headers =
        if body,
          do: [{"content-type", "application/json"}, {"accept", "application/json"}],
          else: [{"accept", "application/json"}]

      {:ok,
       %{
         method: "DELETE",
         url: url,
         headers: headers,
         body: body,
         base: base,
         destination: destination,
         message_id: message_id
       }}
    end
  end

  # The batch ack of what an immediate consume received.
  defp ack_all_call(%{base: base, destination: destination}, messages) do
    entries =
      for message <- messages,
          do: %{"messageId" => message["message_id"], "lockId" => message["lock_id"]}

    %{
      method: "DELETE",
      url: "#{base}/destinations/#{Wire.encode(destination)}/messages",
      headers: [{"content-type", "application/json"}, {"accept", "application/json"}],
      body: Jason.encode!(entries)
    }
  end

  # `<broker_url>/organizations/<org>/environments/<env>`, each part
  # resolved (a Configuration step or a tenant variable may give it).
  defp base(inputs, opts) do
    with {:ok, url} <- required(inputs, ["broker_url"], opts.broker_url, "broker_url"),
         {:ok, url} <- check_url(url),
         {:ok, org} <-
           segment(inputs, ["organization_id"], "organization_id", opts.organization_id),
         {:ok, env} <- segment(inputs, ["environment_id"], "environment_id", opts.environment_id) do
      {:ok, "#{url}/organizations/#{Wire.encode(org)}/environments/#{Wire.encode(env)}"}
    else
      {:error, message} -> {:error, "invalid_config", message}
      {:error, _type, _message} = error -> error
    end
  end

  # A setting resolved and trimmed; `raw` nil is one neither the step nor a
  # Configuration step set.
  defp required(_inputs, _at, nil, key),
    do: {:error, "invalid_config", "#{key} is not set: the step or a Configuration step sets it"}

  defp required(inputs, at, _raw, key) do
    case String.trim(Inputs.resolve(inputs, at)) do
      "" -> {:error, "invalid_config", "#{key} resolved to nothing"}
      value -> {:ok, value}
    end
  end

  # A setting that goes into the URL as one path segment: as `required/4`,
  # at most 256 bytes.
  defp segment(inputs, at, key, raw \\ :stored) do
    with {:ok, value} <- required(inputs, at, raw, key) do
      if byte_size(value) > Wire.max_segment(),
        do: {:error, "invalid_config", "#{key} is over #{Wire.max_segment()} bytes"},
        else: {:ok, value}
    end
  end

  defp resolved(_inputs, _at, nil), do: nil

  defp resolved(inputs, at, _raw) do
    case String.trim(Inputs.resolve(inputs, at)) do
      "" -> nil
      value -> value
    end
  end

  defp publish_id(_inputs, %{message_id: nil}), do: {:ok, uuid4(), true}

  defp publish_id(inputs, _opts) do
    case segment(inputs, ["message_id"], "message_id") do
      {:ok, id} -> {:ok, id, false}
      error -> error
    end
  end

  # The message body: the source's value as text, a value that is not
  # text as JSON; with the content type it has, when known.
  defp message_body(inputs, source, context) do
    case Inputs.read(inputs, source) do
      {:ok, value} when is_binary(value) ->
        if String.valid?(value),
          do: {:ok, value, content_type(source, context)},
          else:
            {:error, "invalid_source",
             "the #{Location.describe(source)} is not text: Anypoint MQ carries text bodies"}

      {:ok, value} ->
        case Jason.encode(value) do
          {:ok, json} ->
            {:ok, json, "application/json"}

          {:error, _reason} ->
            {:error, "invalid_source",
             "the #{Location.describe(source)} cannot be written as JSON"}
        end

      :missing ->
        {:error, "invalid_source", "the #{Location.describe(source)} has no value to publish"}

      {:error, reason} ->
        {:error, "invalid_source",
         "the #{Location.describe(source)} could not be read: #{reason}"}
    end
  end

  defp content_type(%{in: kind, path: nil}, context) when kind in [:request_body, :response_body],
    do: Map.get(context, :content_type)

  defp content_type(_source, _context), do: nil

  defp properties(inputs, pairs, content_type) do
    named =
      Map.new(pairs, fn {name, _value, index} ->
        {name, Inputs.resolve(inputs, ["properties", index, "value"])}
      end)

    has_type? = Enum.any?(Map.keys(named), &(String.downcase(&1) == "content-type"))

    if content_type && not has_type?,
      do: Map.put(named, "Content-Type", content_type),
      else: named
  end

  defp put_present(map, _key, nil), do: map
  defp put_present(map, key, value), do: Map.put(map, key, value)

  # A version 4 UUID, for a published message's id.
  defp uuid4 do
    <<a::48, _::4, b::12, _::2, c::62>> = :crypto.strong_rand_bytes(16)

    <<a::48, 4::4, b::12, 2::2, c::62>>
    |> Base.encode16(case: :lower)
    |> then(fn <<p1::binary-8, p2::binary-4, p3::binary-4, p4::binary-4, p5::binary-12>> ->
      Enum.join([p1, p2, p3, p4, p5], "-")
    end)
  end

  @doc """
  The fingerprint of a resolved call: the operation, method, URL (a
  publish's generated id and a consume's polling time, which change from
  run to run, left out), body and proxy user, so a dry run and the real
  run of the same call agree.
  """
  @spec fingerprint(map(), map()) :: String.t()
  def fingerprint(call, opts) do
    url =
      cond do
        Map.get(call, :generated_id?) ->
          String.replace_suffix(call.url, "/" <> Wire.encode(call.message_id), "")

        Map.has_key?(call, :fingerprint_url) ->
          call.fingerprint_url

        true ->
          call.url
      end

    body = Map.get(call, :fingerprint_body, call.body)

    SavedOutput.fingerprint([
      opts.operation,
      call.method,
      Outbound.unstamp(url),
      body && Outbound.unstamp(body),
      opts.proxy_user_id
    ])
  end

  ## Sending

  # `{:ok, response, calls}` with the body read, or `{:error, type,
  # message, calls, status}`; `calls` in order.
  defp send_call(call, opts, context, deadline) do
    url = Outbound.unstamp(call.url)

    case token(context, url, nil) do
      {:ok, authorization, token_us} ->
        case attempt(call, authorization, opts, context, deadline, token_us) do
          {:ok, %{status: 401} = response, entry} ->
            renew(call, authorization, opts, context, deadline, response, entry)

          {:ok, response, entry} ->
            {:ok, response, [entry]}

          {:error, type, message, entry, status} ->
            {:error, type, message, [entry], status}
        end

      {:error, message, token_us} ->
        {:error, "auth_failed", message, [token_entry(token_us)], nil}
    end
  end

  # A 401 drops the token it was answered for and calls once more with a
  # new one; a second 401 stands.
  defp renew(call, rejected, opts, context, deadline, response, entry) do
    case token(context, Outbound.unstamp(call.url), rejected) do
      {:ok, authorization, token_us} ->
        case attempt(call, authorization, opts, context, deadline, token_us) do
          {:ok, response, again} ->
            {:ok, response, [entry, again]}

          {:error, type, message, again, status} ->
            {:error, type, message, [entry, again], status}
        end

      {:error, _message, _token_us} ->
        {:ok, response, [entry]}
    end
  end

  defp token(context, url, rejected), do: Wire.token(context, url, rejected)

  defp token_entry(us), do: %{token: true, time_us: us}

  defp attempt(call, authorization, opts, context, deadline, token_us) do
    case remaining(deadline) do
      0 ->
        {:error, "timeout", "the step's time ran out before the call",
         %{method: call.method, url: call.url, time_us: token_us}, nil}

      left ->
        request = %{
          method: call.method,
          url: call.url,
          headers: [{"authorization", authorization} | call.headers],
          body: call.body || <<>>
        }

        started = System.monotonic_time(:microsecond)

        result =
          Outbound.call(context, request,
            as: {:proxy_user, opts.proxy_user_id},
            timeout_ms: left,
            cap: Map.get(call, :cap, Outbound.max_response_bytes()),
            redact_credentials?: true,
            references: references(opts)
          )

        spent = System.monotonic_time(:microsecond) - started + token_us
        entry = %{method: call.method, url: call.url, time_us: spent}
        result |> received(entry) |> too_large(call)
    end
  end

  defp received({:ok, %{status: status, body: body, exchange_id: id} = response}, entry) do
    text = Wire.read_body(body)

    {:ok, %{response | body: text}, Map.merge(entry, %{status: status, exchange_id: id})}
  end

  defp received({:error, type, message, details}, entry) do
    entry = Map.put(entry, :exchange_id, Map.get(details, :exchange_id))
    {:error, type, message, entry, Map.get(details, :status)}
  end

  defp received({:error, type, message}, entry), do: {:error, type, message, entry, nil}

  # A consume's answer past `Wire.receive_cap/0` held more than its batch
  # can: the step's author reads fewer a poll.
  defp too_large({:error, "response_too_large" = type, message, entry, status}, %{cap: _consume}),
    do:
      {:error, type,
       "#{message}: the messages of one poll are larger than the step reads; lower batch_size",
       entry, status}

  defp too_large(result, _call), do: result

  # What the call is built from, for `SecretParts.of_call/4`: the URL's
  # templates, and for a call with a body, the publish's source and the
  # templates that go into the body. A template (`${…}`) may carry a part
  # of the exchange that holds a stamped secret reference; a body some
  # template wrote is named by a location kind of no exchange part, which
  # `of_call/4` counts as able to hold one.
  defp references(opts) do
    url =
      [:broker_url, :organization_id, :environment_id, :destination, :message_id, :lock_id]
      |> Enum.map(&Map.get(opts, &1))
      |> Enum.filter(&is_binary/1)
      |> Enum.join("/")

    body_templates =
      [Map.get(opts, :message_id), Map.get(opts, :message_group_id), Map.get(opts, :lock_id)] ++
        Enum.map(Map.get(opts, :properties) || [], fn {_name, value, _index} -> value end)

    source =
      if Enum.any?(body_templates, &(is_binary(&1) and String.contains?(&1, "${"))),
        do: %{in: :templates},
        else: Map.get(opts, :source)

    %{url: url, header_values: [], source: source}
  end

  ## What came back

  defp outcome(_operation, %{status: status, body: body}, _call) when status not in 200..299 do
    {:error, "http_status", "the broker answered #{status}#{Wire.shown(body)}"}
  end

  defp outcome("publish", %{status: status, body: body}, call) do
    case Wire.decode(body) do
      {:ok, %{"status" => "failure"} = answer} ->
        {:error, "mq_failure", "the broker refused the message: #{answer["statusMessage"]}"}

      _successful_or_empty ->
        {:ok, %{"message_id" => call.message_id, "status" => status}}
    end
  end

  defp outcome("consume", %{status: 204}, _call), do: {:ok, consumed([], 204)}

  defp outcome("consume", %{status: status, body: body}, _call) do
    case Wire.decode(body) do
      {:ok, nil} ->
        {:ok, consumed([], status)}

      {:ok, list} when is_list(list) ->
        if Enum.all?(list, &Wire.settleable?/1),
          do: {:ok, consumed(Enum.map(list, &message/1), status)},
          else:
            {:error, "invalid_response",
             "the broker's answer to a consume holds an entry that is not a message with an id and a lock"}

      {:ok, _other} ->
        {:error, "invalid_response", "the broker's answer to a consume is not a list of messages"}

      {:error, message} ->
        {:error, "invalid_response", "the broker's answer to a consume #{message}"}
    end
  end

  defp outcome(operation, %{status: status, body: body}, call)
       when operation in ["ack", "nack"] do
    case Wire.decode(body) do
      {:ok, %{"status" => "failure"} = answer} ->
        {:error, "mq_failure",
         "the broker refused the #{operation} of #{call.message_id}: #{answer["statusMessage"] || "failure"}"}

      _successful ->
        {:ok, %{"message_id" => call.message_id, "status" => status}}
    end
  end

  # `{:ok, acked, refused}`: the messages the broker acked, and the
  # `failure` entries it answered for the rest. A list names each entry by
  # its `messageId` (and `lockId`, where it gives one); one object is the
  # batch's one status, as the API documents the answer: a failure there
  # refuses every message, unless it names one, when it refuses that one.
  # A message the answer does not name as refused counts as acked, an
  # answer that is not JSON too: the call was answered 2xx, and keeping
  # one the broker did delete is safer than losing it from the outputs.
  defp batch_outcome(%{status: status, body: body}, _messages, _destination)
       when status not in 200..299,
       do: {:error, "http_status", "the broker answered the ack #{status}#{Wire.shown(body)}"}

  defp batch_outcome(%{body: body}, messages, destination) do
    case Wire.decode(body) do
      {:ok, list} when is_list(list) ->
        refused_by(list, messages)

      {:ok, %{"status" => "failure", "messageId" => id} = one} when is_binary(id) ->
        refused_by([one], messages)

      {:ok, %{"status" => "failure"} = one} ->
        {:ok, [], Enum.map(messages, fn _message -> one end)}

      {:ok, _successful_or_empty} ->
        {:ok, messages, []}

      {:error, reason} ->
        Logger.warning(
          "Anypoint MQ step: the broker's 2xx answer to the ack of #{destination} #{reason}; " <>
            "the step goes on with every message"
        )

        {:ok, messages, []}
    end
  end

  defp refused_by(answers, messages) do
    failures = Enum.filter(answers, &match?(%{"status" => "failure"}, &1))

    {refused, acked} =
      Enum.split_with(messages, fn message -> Enum.any?(failures, &names?(&1, message)) end)

    {:ok, acked, Enum.map(refused, &refusal(&1, failures))}
  end

  defp names?(entry, %{"message_id" => id, "lock_id" => lock}) do
    Map.get(entry, "messageId") == id and Map.get(entry, "lockId", lock) == lock
  end

  defp refusal(message, failures), do: Enum.find(failures, &names?(&1, message))

  defp consumed(messages, status),
    do: %{
      "messages" => messages,
      "message" => List.first(messages),
      "count" => length(messages),
      "status" => status
    }

  # A received message as the step's outputs give it.
  defp message(%{} = raw) do
    headers = Wire.stringy(Map.get(raw, "headers"))
    text = Wire.body_text(Map.get(raw, "body"))

    %{
      "message_id" => headers["messageId"],
      "lock_id" => headers["lockId"],
      "body" => text,
      "properties" => Wire.stringy(Map.get(raw, "properties")),
      "headers" => headers,
      "delivery_count" => Wire.integer(headers["deliveryCount"]),
      "created" => headers["created"]
    }
    |> with_json(text)
  end

  defp with_json(message, text) do
    case Jason.decode(text) do
      {:ok, value} when is_map(value) or is_list(value) -> Map.put(message, "json", value)
      _not_a_document -> message
    end
  end

  # A played preview's record: the call as sent and the answer as it came.
  defp record(call, response, context) do
    if Map.get(context, :play?) == true do
      %{
        "request" => %{
          "method" => call.method,
          "url" => call.url,
          "headers" => Enum.map(call.headers, fn {name, value} -> [name, value] end),
          "body" => SavedOutput.copy_body(call.body)
        },
        "response" => %{
          "status" => response.status,
          "headers" => Enum.map(response.headers, fn {name, value} -> [name, value] end),
          "body" => SavedOutput.copy_body(response.body),
          "exchange_id" => response.exchange_id
        }
      }
    end
  end

  defp time_left(context), do: Map.get(context, :time_left_ms, 10_000)

  defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)
end
