defmodule Alternera.Plugins.AnypointMq.Source do
  @moduledoc """
  An Anypoint MQ queue as a message source
  (`Alternera.Plugin.Provisional.Source`), which a source trigger
  reads: the proxy's runner polls it, runs a pipeline once per message and
  settles each message by how its run ended.

  Its settings name the queue: `broker_url`, `organization_id`,
  `environment_id` and `destination`. A source stands in no pipeline, so no
  Configuration step fills them: each is set here, and a tenant variable
  (`{{NAME}}`) fills one when the source opens. The broker's token is the
  tenant's auth profile for the broker's host, as for the step
  (`Wire.token/3`): an OAuth2 client credentials profile whose token URL is
  the broker's `/authorize`. How long a poll waits, how long a message
  stays locked and how many come at once are the runner's, not settings.

  The calls, under
  `<broker_url>/organizations/<org>/environments/<env>/destinations/<destination>`:

    * receive: `GET …/messages` with `batchSize` the runner's free slots
      (at most 10), `pollingTime` the runner's wait (at most 20 000 ms) and
      `lockTtl` the hold (at most 43 200 000 ms, `max_hold_ms`, since the
      runner's retry delays are counted within it); `204`, or an empty
      answer, is none; the call may take the wait and 5 000 ms more, and
      reads up to `Wire.receive_cap/0` of the answer, room for one of the
      broker's largest messages; a larger answer is `response_too_large`,
      on which the runner asks for fewer;
    * settle, ten entries a call: an ack is `DELETE …/messages` with
      `[{messageId, lockId}]`; `{:retry, delay}` sets the lock's time to
      live to the delay, `PATCH …/messages/locks` with
      `[{messageId, lockId, ttl}]`, so the lock lapses and the broker
      delivers the message again then; `{:retry, 0}` and `:reject` release
      the lock, `DELETE …/messages/locks`, so it comes back at once. The
      proxy's runner settles a reject as a retry with a delay
      (`Verdict.settle_as/4`), and the queue's dead-letter queue moves the
      message on after its delivery limit.

  The broker's API documents the lock's `ttl` in seconds, at most 12 hours,
  while a receive's `lockTtl` is in milliseconds; the delay is sent in
  whole seconds, rounded up, at least 1 and at most 43 200. That has been
  read from the API's description, not tried against a broker.

  A batch answered with each entry's `status` settles each by its own
  (matched by message and lock), one the answer leaves out by the 2xx
  unless the answer names a failure; the
  ack and nack batches are documented to answer one `status` for all, which
  then settles every entry alike. A `401` drops the token and calls once
  more with a new one.

  A message's `id` is its `messageId`, its `handle` `%{"message_id",
  "lock_id"}`, `receive_count` its `deliveryCount` and `sent_at` its
  `created` (an HTTP date or epoch milliseconds). Its attributes are its
  properties, each value as text.

  Every call goes through `Plugin.Provisional.Outbound` as the trigger's
  proxy user, its `Authorization` redacted, as a step's does. The trigger's
  `record_source_calls` says which the proxy records; `empty_receive?/2`
  tells it a receive that brought nothing.
  """

  @behaviour Alternera.Plugin.Provisional.Source

  alias Alternera.Plugin.Provisional.Outbound
  alias Alternera.Plugin.Provisional.Source, as: Contract
  alias Alternera.Plugins.AnypointMq.Wire

  # The broker's own limits: messages a receive or a batch takes, the
  # longest a receive waits, and the longest a lock's time to live can be
  # set to (12 hours; a receive's `lockTtl` takes 24, but a retry's delay
  # is a lock change, so the hold the runner counts on is the shorter).
  @max_batch 10
  @max_wait_ms 20_000
  @max_ttl_s 43_200
  @max_lock_ms @max_ttl_s * 1000
  # What a receive's call may take beyond its wait.
  @call_margin_ms 5_000
  # A settle's call.
  @settle_timeout_ms 10_000
  @variable "{{"
  @segments ~w(organization_id environment_id destination)
  @months ~w(Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec)

  @impl true
  def source_schema do
    [
      %{
        key: "broker_url",
        label: "Broker URL",
        type: :string,
        required: true,
        description:
          "The broker's REST API, `https://mq-<region>.anypoint.mulesoft.com/api/v1`, or a tenant variable `{{NAME}}` that holds it."
      },
      %{
        key: "organization_id",
        label: "Organization id",
        type: :string,
        required: true,
        description: "The Anypoint organization's id, often `{{MQ_ORG}}`."
      },
      %{
        key: "environment_id",
        label: "Environment id",
        type: :string,
        required: true,
        description: "The Anypoint environment's id, often `{{MQ_ENV}}`."
      },
      %{
        key: "destination",
        label: "Queue",
        type: :string,
        required: true,
        description: "The queue the trigger reads."
      }
    ]
  end

  @impl true
  def source_init(settings) when is_map(settings) do
    checks = [
      broker_url(Map.get(settings, "broker_url"))
      | Enum.map(@segments, &segment(&1, Map.get(settings, &1)))
    ]

    case for({:error, message} <- checks, do: message) do
      [] ->
        [{:ok, url}, {:ok, org}, {:ok, env}, {:ok, destination}] = checks

        {:ok,
         %{broker_url: url, organization_id: org, environment_id: env, destination: destination}}

      messages ->
        {:error, messages}
    end
  end

  # As stored the URL may be a tenant variable, checked when it is filled.
  defp broker_url(url) when is_binary(url) do
    url = String.trim(url)

    cond do
      url == "" -> {:error, "broker_url is required: the broker's REST API"}
      String.contains?(url, @variable) -> {:ok, url}
      true -> Wire.check_url(url)
    end
  end

  defp broker_url(_url), do: {:error, "broker_url is required: the broker's REST API"}

  defp segment(key, value) when is_binary(value) do
    value = String.trim(value)

    cond do
      value == "" ->
        {:error, "#{key} is required"}

      byte_size(value) > Wire.max_segment() ->
        {:error, "#{key} is over #{Wire.max_segment()} bytes"}

      true ->
        {:ok, value}
    end
  end

  defp segment(key, _value), do: {:error, "#{key} is required"}

  @impl true
  def capabilities(_opts),
    do: %{max_batch: @max_batch, max_wait_ms: @max_wait_ms, max_hold_ms: @max_lock_ms}

  @impl true
  def open(opts, context) do
    with {:ok, url} <- filled(:broker_url, opts.broker_url),
         {:ok, org} <- filled(:organization_id, opts.organization_id),
         {:ok, env} <- filled(:environment_id, opts.environment_id),
         {:ok, destination} <- filled(:destination, opts.destination) do
      {:ok,
       %{
         messages:
           "#{url}/organizations/#{Wire.encode(org)}/environments/#{Wire.encode(env)}" <>
             "/destinations/#{Wire.encode(destination)}/messages",
         context: context
       }}
    end
  end

  # A setting with its tenant variables filled in, checked again: a
  # variable may have held anything.
  defp filled(key, value) do
    checked =
      cond do
        String.contains?(value, @variable) ->
          {:error, "#{key} holds a tenant variable that is not set"}

        key == :broker_url ->
          Wire.check_url(value)

        true ->
          segment(Atom.to_string(key), value)
      end

    case checked do
      {:ok, value} -> {:ok, value}
      {:error, message} -> {:error, "invalid_config", message}
    end
  end

  @impl true
  def receive(session, max, wait_ms, hold_ms) do
    polling = min(wait_ms, @max_wait_ms)

    query =
      URI.encode_query(%{
        "pollingTime" => polling,
        "batchSize" => min(max, @max_batch),
        "lockTtl" => min(hold_ms, @max_lock_ms)
      })

    request = %{
      method: "GET",
      url: session.messages <> "?" <> query,
      headers: [{"accept", "application/json"}],
      body: <<>>
    }

    case call(session, request, polling + @call_margin_ms, Wire.receive_cap()) do
      {:ok, %{status: 204}} ->
        {:ok, []}

      {:ok, %{status: status, body: body}} when status in 200..299 ->
        received(body)

      {:ok, %{status: status, body: body}} ->
        {:error, "http_status", "the broker answered a receive #{status}#{Wire.shown(body)}"}

      {:error, _type, _message} = failure ->
        failure
    end
  end

  defp received(body) do
    case Wire.decode(body) do
      {:ok, nil} ->
        {:ok, []}

      {:ok, list} when is_list(list) ->
        if Enum.all?(list, &Wire.settleable?/1),
          do: {:ok, Enum.map(list, &message/1)},
          else:
            {:error, "invalid_response",
             "the broker's answer to a receive holds an entry that is not a message with an id and a lock"}

      {:ok, _other} ->
        {:error, "invalid_response", "the broker's answer to a receive is not a list of messages"}

      {:error, message} ->
        {:error, "invalid_response", "the broker's answer to a receive #{message}"}
    end
  end

  defp message(%{} = raw) do
    headers = Wire.stringy(Map.get(raw, "headers"))

    %{
      id: headers["messageId"],
      handle: %{"message_id" => headers["messageId"], "lock_id" => headers["lockId"]},
      body: Wire.body_text(Map.get(raw, "body")),
      attributes: attributes(Map.get(raw, "properties")),
      receive_count: positive(headers["deliveryCount"]),
      sent_at: sent_at(headers["created"])
    }
  end

  # Each property as text; one with no text form (a list, an object) is
  # written as JSON.
  defp attributes(%{} = properties) do
    for {name, value} <- properties, not is_nil(value), into: %{} do
      {to_string(name), text(value)}
    end
  end

  defp attributes(_none), do: %{}

  defp text(value) when is_binary(value), do: value
  defp text(value) when is_number(value) or is_boolean(value), do: to_string(value)
  defp text(value), do: Jason.encode!(value)

  defp positive(value) do
    case Wire.integer(value) do
      count when is_integer(count) and count > 0 -> count
      _other -> nil
    end
  end

  @doc """
  A message's `created` header as a time: an HTTP date (`Sat, 1 Jan 2022
  02:08:22 GMT`) or epoch milliseconds; nil for anything else.
  """
  @spec sent_at(term()) :: DateTime.t() | nil
  def sent_at(value) when is_integer(value) do
    case DateTime.from_unix(value, :millisecond) do
      {:ok, at} -> at
      {:error, _reason} -> nil
    end
  end

  def sent_at(value) when is_binary(value) do
    case Regex.run(
           ~r/^\w{3}, (\d{1,2}) (\w{3}) (\d{4}) (\d{2}):(\d{2}):(\d{2}) GMT$/,
           String.trim(value)
         ) do
      [_all, day, month, year, hour, minute, second] ->
        with index when is_integer(index) <- Enum.find_index(@months, &(&1 == month)),
             {:ok, date} <- Date.new(int(year), index + 1, int(day)),
             {:ok, time} <- Time.new(int(hour), int(minute), int(second)),
             {:ok, at} <- DateTime.new(date, time, "Etc/UTC") do
          at
        else
          _other -> nil
        end

      nil ->
        if value =~ ~r/^\d+$/, do: sent_at(String.to_integer(value)), else: nil
    end
  end

  def sent_at(_value), do: nil

  defp int(text), do: String.to_integer(text)

  @impl true
  def settle(session, verdicts) do
    answers =
      verdicts
      |> Enum.group_by(&kind/1)
      |> Enum.flat_map(fn {kind, entries} ->
        entries |> Enum.chunk_every(@max_batch) |> Enum.flat_map(&settle_batch(session, kind, &1))
      end)
      |> Map.new()

    # Answered in the order asked.
    {:ok, Enum.map(verdicts, fn {handle, _verdict} -> {handle, Map.fetch!(answers, handle)} end)}
  end

  defp kind({_handle, :ack}), do: :ack
  defp kind({_handle, {:retry, delay}}) when is_integer(delay) and delay > 0, do: :delay
  defp kind({_handle, _now_or_reject}), do: :release

  defp settle_batch(session, kind, entries) do
    {method, path, action} = batch(kind)

    rows =
      Enum.map(entries, fn {handle, verdict} ->
        row = %{"messageId" => handle["message_id"], "lockId" => handle["lock_id"]}
        if kind == :delay, do: Map.put(row, "ttl", ttl_s(verdict)), else: row
      end)

    request = %{
      method: method,
      url: session.messages <> path,
      headers: [{"content-type", "application/json"}, {"accept", "application/json"}],
      body: Jason.encode!(rows)
    }

    case call(session, request, @settle_timeout_ms) do
      {:ok, %{status: status, body: body}} when status in 200..299 ->
        settled(entries, body, action)

      {:ok, %{status: status, body: body}} ->
        all(
          entries,
          {:error, "http_status",
           "the broker answered the #{action} #{status}#{Wire.shown(body)}"}
        )

      {:error, type, message} ->
        all(entries, {:error, type, message})
    end
  end

  defp batch(:ack), do: {"DELETE", "", "ack"}
  defp batch(:release), do: {"DELETE", "/locks", "nack"}
  defp batch(:delay), do: {"PATCH", "/locks", "lock change"}

  # A delay in whole seconds, rounded up, within what the broker takes.
  defp ttl_s({:retry, ms}), do: ms |> Kernel.+(999) |> div(1000) |> max(1) |> min(@max_ttl_s)

  # Each entry by its own status where the answer gives one (a list naming
  # its message, by its lock too when the list gives locks: one message can
  # be held under two locks after one lapsed), else every entry by the
  # answer's one status; an answer with no status (an empty one) is the
  # broker's 2xx alone, and so is a list that names no failure for an entry
  # it does not name.
  defp settled(entries, body, action) do
    case Wire.decode(body) do
      {:ok, list} when is_list(list) ->
        rows = Enum.filter(list, &is_map/1)
        failed? = Enum.any?(rows, &match?(%{"status" => "failure"}, &1))

        Enum.map(entries, fn {handle, _verdict} ->
          case named(rows, handle) do
            %{} = entry ->
              {handle, status(entry, action, handle["message_id"])}

            nil when failed? ->
              {handle,
               {:error, "invalid_response",
                "the broker's answer to the #{action} names a failure but not this message"}}

            nil ->
              {handle, :ok}
          end
        end)

      {:ok, %{} = one} ->
        all(entries, status(one, action, nil))

      {:ok, nil} ->
        all(entries, :ok)

      {:ok, _other} ->
        all(
          entries,
          {:error, "invalid_response", "the broker's answer to the #{action} is not a status"}
        )

      {:error, message} ->
        all(
          entries,
          {:error, "invalid_response", "the broker's answer to the #{action} #{message}"}
        )
    end
  end

  defp named(rows, %{"message_id" => id, "lock_id" => lock}) do
    Enum.find(rows, &match?(%{"messageId" => ^id, "lockId" => ^lock}, &1)) ||
      Enum.find(rows, fn row ->
        case {Map.get(row, "messageId"), Map.get(row, "lockId")} do
          {^id, nil} -> true
          {nil, ^lock} -> true
          _other -> false
        end
      end)
  end

  defp status(%{"status" => "failure"} = entry, action, id) do
    named = if id, do: " of #{id}", else: ""

    {:error, "mq_failure",
     "the broker refused the #{action}#{named}: #{entry["statusMessage"] || "failure"}"}
  end

  defp status(_successful, _action, _id), do: :ok

  defp all(entries, result), do: Enum.map(entries, fn {handle, _verdict} -> {handle, result} end)

  @impl true
  def close(_session, _reason), do: :ok

  # A receive (`GET …/messages`) answered 204, or 2xx with no body or an
  # empty list. Anything else, an unreadable answer among them, is worth
  # recording.
  @impl true
  def empty_receive?(%{method: "GET", url: url}, %{status: status, body: body})
      when is_integer(status) do
    receive? =
      url |> URI.parse() |> Map.get(:path, "") |> to_string() |> String.ends_with?("/messages")

    receive? and
      (status == 204 or
         (status in 200..299 and is_binary(body) and Wire.decode(body) in [{:ok, nil}, {:ok, []}]))
  end

  def empty_receive?(_request, _response), do: false

  # One call with the auth profile's token, once more with a new one when
  # the broker answers 401: `{:ok, %{status, body}}`, the body read whole,
  # or a failure.
  defp call(%{context: context}, request, timeout_ms, cap \\ Outbound.max_response_bytes()) do
    url = Outbound.unstamp(request.url)

    with {:ok, authorization, _us} <- token(context, url, nil),
         {:ok, %{status: 401}} <- send_call(context, request, authorization, timeout_ms, cap),
         {:ok, renewed, _us} <- token(context, url, authorization) do
      send_call(context, request, renewed, timeout_ms, cap)
    end
  end

  defp token(context, url, renew) do
    case Wire.token(context, url, renew) do
      {:ok, value, us} -> {:ok, value, us}
      {:error, message, _us} -> {:error, "auth_failed", message}
    end
  end

  defp send_call(context, request, authorization, timeout_ms, cap) do
    request = %{request | headers: [{"authorization", authorization} | request.headers]}

    context
    |> Contract.call_context(timeout_ms)
    |> Outbound.call(request,
      as: {:proxy_user, context.proxy_user_id},
      timeout_ms: timeout_ms,
      cap: cap,
      redact_credentials?: true
    )
    |> case do
      {:ok, %{status: status, body: body}} -> {:ok, %{status: status, body: Wire.read_body(body)}}
      {:error, type, message, _details} -> {:error, type, message}
      {:error, type, message} -> {:error, type, message}
    end
  end
end
