defmodule Alternera.Plugins.AnypointMq do
  @moduledoc """
  Publishes to and consumes from Anypoint MQ queues and exchanges, through
  the broker's REST API. One step does one `operation`:

    * `publish` sends one message to a destination: its body is the step's
      `source` (the side's body by default), with `properties`, an optional
      `message_id` (a new UUID by default), `message_group_id` (FIFO
      queues) and `delivery_delay_ms`;
    * `consume` long-polls a queue for up to `batch_size` messages, waiting
      up to `polling_time_ms` for the first, and locks each for
      `lock_ttl_ms`. Its outputs are the messages (`messages`, `message`
      the first, `count`). A poll that brings none ends the pipeline with
      nothing (`when_empty: "return"`, the default), which a trigger's run
      counts as empty, or goes on with no messages (`"continue"`). With
      `ack: "immediate"` the messages are acknowledged as they arrive
      (at most once); the default, `"manual"`, leaves that to later steps;
    * `ack` acknowledges one message (`message_id` and `lock_id`), which
      deletes it from the queue;
    * `nack` releases a message's lock, so the queue delivers it again.

      %{"operation" => "consume",
        "broker_url" => "https://mq-us-east-1.anypoint.mulesoft.com/api/v1",
        "organization_id" => "{{MQ_ORG}}", "environment_id" => "{{MQ_ENV}}",
        "destination" => "orders",
        "proxy_user_id" => "0192…",
        "batch_size" => 5}

  A source trigger (`Pipelines.Trigger`, mode message, source
  `anypoint_mq`) reads a queue itself through `AnypointMq.Source`: it runs
  its pipeline once per message and acknowledges, releases or delays each
  by how its run ended. A pipeline can also consume with the step, run by a
  continuous trigger: a consume step, a For each over its messages that
  does the work and acknowledges each message (`${input.item.message_id}`,
  `${input.item.lock_id}`), and nothing when the poll was empty.

  ## The calls

  Every call goes to the forward side as the proxy user `proxy_user_id`
  names (`Plugin.Provisional.Outbound`), as a Request step's does, and is
  recorded as an exchange of its own under the step's. It carries the
  token of the tenant's auth profile for the broker's host
  (`Plugin.Provisional.Credentials.for_call/3`): an OAuth2 client
  credentials profile whose token URL is the broker's `/authorize`, with
  the client app's id and secret. The step holds no credentials, and a
  `401` gets one more call with a token fetched then. No profile, or no
  token, fails the step `auth_failed` and sends nothing.

  `broker_url`, `organization_id` and `environment_id` may be set by a
  Configuration step (`configurable`), so one Configuration step names the
  broker for every step after it; each is a plain template, so a tenant
  variable (`{{MQ_ORG}}`) fills it too. `destination`, `message_id`,
  `lock_id`, `message_group_id` and the properties' values are plain
  templates: none holds a secret, since the broker's credentials come
  from the tenant's auth profile and every one of them is carried in the
  message, which the broker keeps and hands to its consumers.

  ## Results

  A status outside 2xx fails `http_status`, with the status and the start
  of the broker's answer; an ack or nack the broker answers with `status:
  "failure"` (an expired lock) fails `mq_failure`; an answer that is not
  the JSON it should be fails `invalid_response`. A failed call keeps the
  outbound call's type (`connection`, `timeout`, `tls`, …).

  A message is `%{"message_id", "lock_id", "body", "properties",
  "headers", "delivery_count", "created"}`, plus `"json"` when its body
  parses as JSON.

  ## In the preview

  The step reaches outside (`side_effect?/0`): a preview sends nothing and
  says what it would call, with the call's `fingerprint`; a played one
  runs for real and returns its `record`. In a request phase that runs
  provisionally it waits for the deciding pass.
  """

  use Alternera.Plugin,
    id: "anypoint_mq",
    docs: "../../../docs/anypoint_mq.md",
    guide: "../../../docs/guide.md",
    name: "Anypoint MQ",
    description:
      "Publishes a message to an Anypoint MQ queue or exchange, consumes messages from a queue with a long poll, or acknowledges or releases one. A source trigger can read a queue itself, its pipeline run once per message; a continuous trigger can run a pipeline that consumes with this step. The calls go out as a proxy user with the token of the tenant's auth profile for the broker.",
    directional: true,
    stoppable: true,
    run_in_task: true,
    exchange: true

  @behaviour Alternera.Plugin.Provisional.Editing

  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Targets
  alias Alternera.Plugins.AnypointMq.Broker

  @operations ~w(publish consume ack nack)
  @directions ~w(request response answer)
  @when_empty ~w(return continue)
  @ack_modes ~w(manual immediate)

  @common ~w(operation direction broker_url organization_id environment_id destination proxy_user_id targets)
  @by_operation %{
    "publish" => ~w(source message_id message_group_id delivery_delay_ms properties),
    "consume" => ~w(polling_time_ms batch_size lock_ttl_ms when_empty ack),
    "ack" => ~w(message_id lock_id),
    "nack" => ~w(message_id lock_id)
  }

  # The broker's own limits (its REST API's).
  @polling_time_ms {0, 20_000}
  @batch_size {1, 10}
  @lock_ttl_ms {1_000, 86_400_000}
  @delivery_delay_ms {0, 900_000}
  @default_polling_time_ms 10_000
  @default_batch_size 1
  @default_lock_ttl_ms 120_000
  @max_destination 127
  @max_id 256
  @max_properties 64

  # A proxy user's id: a UUID in its hyphenated form, either case.
  @uuid ~r/\A[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\z/

  @doc "The queue as a message source, for a source trigger (`AnypointMq.Source`)."
  @spec source() :: module()
  def source, do: Alternera.Plugins.AnypointMq.Source

  @doc "The operations a step does."
  @spec operations() :: [String.t()]
  def operations, do: @operations

  @doc "The settings keys `operation` takes beside the common ones."
  @spec operation_keys(String.t()) :: [String.t()]
  def operation_keys(operation), do: Map.get(@by_operation, operation, [])

  @doc "A consume step's defaults, by key."
  @spec defaults() :: %{String.t() => term()}
  def defaults,
    do: %{
      "polling_time_ms" => @default_polling_time_ms,
      "batch_size" => @default_batch_size,
      "lock_ttl_ms" => @default_lock_ttl_ms,
      "when_empty" => "return",
      "ack" => "manual"
    }

  @doc "The inclusive range of a number setting."
  @spec range(String.t()) :: {integer(), integer()}
  def range("polling_time_ms"), do: @polling_time_ms
  def range("batch_size"), do: @batch_size
  def range("lock_ttl_ms"), do: @lock_ttl_ms
  def range("delivery_delay_ms"), do: @delivery_delay_ms

  ## Settings

  @impl true
  def init(settings) when is_map(settings) do
    settings = Map.new(settings, fn {key, value} -> {to_string(key), value} end)

    with {:ok, operation} <- operation(settings),
         :ok <- known_keys(settings, operation),
         {:ok, direction, access} <- direction(Map.get(settings, "direction")),
         {:ok, broker_url} <- broker_url(Map.get(settings, "broker_url")),
         {:ok, organization_id} <- optional_text(settings, "organization_id", @max_id),
         {:ok, environment_id} <- optional_text(settings, "environment_id", @max_id),
         {:ok, destination} <- destination(Map.get(settings, "destination")),
         {:ok, user} <- proxy_user(Map.get(settings, "proxy_user_id")),
         {:ok, own} <- operation_opts(operation, settings, direction, access),
         {:ok, rows} <- rows(settings, access) do
      {:ok,
       Map.merge(own, %{
         operation: operation,
         direction: direction,
         broker_url: broker_url,
         organization_id: organization_id,
         environment_id: environment_id,
         destination: destination,
         proxy_user_id: user,
         targets: rows
       })}
    else
      {:error, message} -> {:error, ["Anypoint MQ: " <> message]}
    end
  end

  def init(_settings), do: {:error, ["Anypoint MQ: settings are an object"]}

  defp operation(%{"operation" => operation}) when operation in @operations, do: {:ok, operation}

  defp operation(%{"operation" => other}),
    do: {:error, "operation #{inspect(other)} is not one of #{Enum.join(@operations, ", ")}"}

  defp operation(_settings),
    do: {:error, "operation is required: one of #{Enum.join(@operations, ", ")}"}

  defp known_keys(settings, operation) do
    case Map.keys(settings) -- (@common ++ operation_keys(operation)) do
      [] ->
        :ok

      unknown ->
        {:error, "a #{operation} step does not take #{Enum.join(Enum.sort(unknown), ", ")}"}
    end
  end

  defp direction(direction) when direction in @directions do
    case direction do
      "answer" -> {:ok, :answer, :answer}
      side -> {:ok, String.to_existing_atom(side), String.to_existing_atom(side)}
    end
  end

  defp direction(nil),
    do: {:error, "a step needs a direction (its section gives it)"}

  defp direction(other),
    do: {:error, "direction #{inspect(other)} is not one of #{Enum.join(@directions, ", ")}"}

  # Empty is left to a Configuration step (the runner fails the step
  # `not_configured` when none sets it). A literal is checked here; one
  # with a reference when it is resolved.
  defp broker_url(nil), do: {:ok, nil}

  defp broker_url(url) when is_binary(url) do
    url = String.trim(url)

    cond do
      url == "" -> {:ok, nil}
      template?(url) -> {:ok, url}
      true -> Broker.check_url(url)
    end
  end

  defp broker_url(_other), do: {:error, "broker_url is a URL"}

  defp optional_text(settings, key, max) do
    case Map.get(settings, key) do
      nil -> {:ok, nil}
      text when is_binary(text) -> text |> String.trim() |> checked_text(key, max)
      _other -> {:error, "#{key} is text"}
    end
  end

  defp checked_text("", _key, _max), do: {:ok, nil}

  defp checked_text(text, key, max) do
    if byte_size(text) > max,
      do: {:error, "#{key} is at most #{max} bytes"},
      else: {:ok, text}
  end

  defp required_text(settings, key, max, what) do
    case optional_text(settings, key, max) do
      {:ok, nil} -> {:error, "#{key} is required: #{what}"}
      other -> other
    end
  end

  defp destination(destination) when is_binary(destination) do
    case String.trim(destination) do
      "" ->
        {:error, "destination is required: the queue or exchange"}

      text ->
        if not template?(text) and byte_size(text) > @max_destination,
          do: {:error, "destination is at most #{@max_destination} bytes"},
          else: {:ok, text}
    end
  end

  defp destination(nil), do: {:error, "destination is required: the queue or exchange"}
  defp destination(_other), do: {:error, "destination is text"}

  defp proxy_user(id) when is_binary(id) do
    id = String.trim(id)

    if Regex.match?(@uuid, id),
      do: {:ok, String.downcase(id)},
      else: {:error, "proxy_user_id is not a proxy user's id"}
  end

  defp proxy_user(_none),
    do: {:error, "proxy_user_id is required: the proxy user the calls are made as"}

  defp operation_opts("publish", settings, direction, access) do
    with {:ok, source} <- source(settings, direction, access),
         {:ok, message_id} <- optional_text(settings, "message_id", @max_id),
         {:ok, group} <- optional_text(settings, "message_group_id", @max_id),
         {:ok, delay} <- number(settings, "delivery_delay_ms", nil),
         {:ok, properties} <- properties(Map.get(settings, "properties")) do
      {:ok,
       %{
         source: source,
         message_id: message_id,
         message_group_id: group,
         delivery_delay_ms: delay,
         properties: properties
       }}
    end
  end

  defp operation_opts("consume", settings, _direction, _access) do
    with {:ok, polling} <- number(settings, "polling_time_ms", @default_polling_time_ms),
         {:ok, batch} <- number(settings, "batch_size", @default_batch_size),
         {:ok, lock_ttl} <- number(settings, "lock_ttl_ms", @default_lock_ttl_ms),
         {:ok, when_empty} <- choice(settings, "when_empty", @when_empty),
         {:ok, ack} <- choice(settings, "ack", @ack_modes) do
      {:ok,
       %{
         polling_time_ms: polling,
         batch_size: batch,
         lock_ttl_ms: lock_ttl,
         when_empty: when_empty,
         ack: ack
       }}
    end
  end

  defp operation_opts(operation, settings, _direction, _access) when operation in ~w(ack nack) do
    with {:ok, message_id} <-
           required_text(settings, "message_id", @max_id, "the message's id"),
         {:ok, lock_id} <-
           required_text(settings, "lock_id", @max_id, "the lock its consume took") do
      {:ok, %{message_id: message_id, lock_id: lock_id}}
    end
  end

  # Left out, the source is the side's own body: the request's in Before
  # and an Implementation, the response's in After.
  defp source(settings, direction, access) do
    case Map.get(settings, "source") do
      nil ->
        {:ok, own_body(direction)}

      %{} = raw ->
        with {:ok, location} <- Location.parse(raw),
             :ok <- Location.allowed(location, access, :read) do
          {:ok, location}
        else
          {:error, message} -> {:error, "source: " <> message}
        end

      _other ->
        {:error, "source is a place of the exchange"}
    end
  end

  defp own_body(direction),
    do: %{in: Location.own_body(Location.phase_side(direction)), path: nil}

  defp number(settings, key, default) do
    case Map.get(settings, key) do
      nil ->
        {:ok, default}

      value when is_integer(value) ->
        {min, max} = range(key)

        if value in min..max,
          do: {:ok, value},
          else: {:error, "#{key} is #{min} to #{max}"}

      other ->
        {:error, "#{key} is a whole number, not #{inspect(other)}"}
    end
  end

  defp choice(settings, key, values) do
    case Map.get(settings, key) do
      nil -> {:ok, String.to_existing_atom(hd(values))}
      value when is_binary(value) -> choice_value(value, key, values)
      other -> {:error, "#{key} #{inspect(other)} is not one of #{Enum.join(values, ", ")}"}
    end
  end

  defp choice_value(value, key, values) do
    if value in values,
      do: {:ok, String.to_existing_atom(value)},
      else: {:error, "#{key} #{inspect(value)} is not one of #{Enum.join(values, ", ")}"}
  end

  defp properties(nil), do: {:ok, []}

  defp properties(list) when is_list(list) and length(list) > @max_properties,
    do: {:error, "a message takes at most #{@max_properties} properties"}

  # Each property as `{name, value, index}`, `index` its place in the
  # stored list, which its value's template is resolved at. A row with
  # neither a name nor a value is one the editor just added, and is left out.
  defp properties(list) when is_list(list) do
    list
    |> Enum.with_index()
    |> Enum.reject(fn {entry, _index} -> blank_property?(entry) end)
    |> Enum.reduce_while({:ok, []}, fn {entry, index}, {:ok, acc} ->
      at = index + 1

      case property(entry) do
        {:ok, {name, value}} ->
          if List.keymember?(acc, name, 0),
            do: {:halt, {:error, "property #{at}: #{name} is named twice"}},
            else: {:cont, {:ok, [{name, value, index} | acc]}}

        {:error, message} ->
          {:halt, {:error, "property #{at}: #{message}"}}
      end
    end)
    |> case do
      {:ok, pairs} -> {:ok, Enum.reverse(pairs)}
      error -> error
    end
  end

  defp properties(_other), do: {:error, "properties is a list of {name, value}"}

  defp blank_property?(%{"name" => name, "value" => value})
       when is_binary(name) and is_binary(value),
       do: String.trim(name) == "" and value == ""

  defp blank_property?(_entry), do: false

  defp property(%{"name" => name, "value" => value}) when is_binary(name) and is_binary(value) do
    case String.trim(name) do
      "" -> {:error, "a property needs a name"}
      name when byte_size(name) > @max_id -> {:error, "a name is at most #{@max_id} bytes"}
      name -> {:ok, {name, value}}
    end
  end

  defp property(%{"name" => _name}), do: {:error, "a property's value is text"}
  defp property(_entry), do: {:error, "a property is a {name, value} object"}

  defp rows(settings, access) do
    case Targets.parse(settings, outputs(), access) do
      {:ok, rows} -> {:ok, rows}
      {:error, message} -> {:error, message}
    end
  end

  defp template?(text), do: String.contains?(text, "${") or String.contains?(text, "{{")

  ## Outputs

  @impl true
  def outputs do
    [
      %{
        name: "messages",
        label: "Messages",
        description:
          "The messages a consume received, a list (empty when none came): each with message_id, lock_id, body, json (when the body is JSON), properties, headers, delivery_count and created",
        kind: :value,
        keyed?: false,
        default?: true
      },
      %{
        name: "message",
        label: "First message",
        description:
          "The first message a consume received, as in messages; nothing when none came",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "count",
        label: "Count",
        description: "How many messages a consume received",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "message_id",
        label: "Message id",
        description: "The id of the message a publish sent, or an ack or nack settled",
        kind: :value,
        keyed?: false,
        default?: false
      },
      %{
        name: "status",
        label: "Status",
        description: "The status the broker answered the call with",
        kind: :status,
        keyed?: false,
        default?: false
      }
    ]
  end

  ## The runner's view of the step

  @impl true
  def side_effect?, do: true

  # A publish without a source reads its side's own body, which puts it in
  # that body's phase (`Plugin.Signature`); the schema's `source` role
  # covers one that names its source.
  @impl Alternera.Plugin
  def signature(settings, derived) do
    settings = Map.new(settings, fn {key, value} -> {to_string(key), value} end)

    if Map.get(settings, "operation") == "publish" and not Map.has_key?(settings, "source") do
      own = %{location: own_body(derived.direction || :request), at: []}
      %{derived | reads: derived.reads ++ [own]}
    else
      derived
    end
  end

  # In a request phase that runs provisionally the step waits for the
  # deciding pass; in a preview it says what it would call; else it calls.
  @impl true
  def call(inputs, opts, context) do
    cond do
      Map.get(context, :provisional?) == true ->
        {:ok, [], %{deferred: true, needs_body: true}}

      Map.get(context, :dry_run?) == true ->
        {:ok, [], Broker.would_call(inputs, opts, context)}

      true ->
        Broker.run(inputs, opts, context)
    end
  end

  ## The editor and the reference

  @impl true
  def editor, do: Alternera.Plugins.AnypointMq.Editor

  @impl Alternera.Plugin.Provisional.Editing
  def initial_settings(_side), do: %{"operation" => "publish", "destination" => ""}

  @impl Alternera.Plugin.Provisional.Editing
  def configuration_toggle?, do: true

  @impl true
  def raises(settings) when is_map(settings) do
    calls =
      ~w(auth_failed http_status invalid_config connection response_too_large tls timeout) ++
        ~w(unavailable) ++
        ~w(blocked not_found invalid_request depth_exceeded forward_pipeline_failed)

    case Map.get(settings, "operation") do
      "publish" ->
        calls ++ ["invalid_source", "mq_failure"]

      "consume" ->
        consumed = calls ++ ["invalid_response"]
        if Map.get(settings, "ack") == "immediate", do: consumed ++ ["mq_failure"], else: consumed

      operation when operation in ~w(ack nack) ->
        calls ++ ["mq_failure"]

      _other ->
        calls
    end
  end

  def raises(_settings), do: []

  @impl true
  def describe(%{"operation" => "publish", "destination" => destination}),
    do: "Publishes to #{destination}"

  def describe(%{"operation" => "consume", "destination" => destination}),
    do: "Consumes from #{destination}"

  def describe(%{"operation" => "ack", "destination" => destination}),
    do: "Acknowledges a message of #{destination}"

  def describe(%{"operation" => "nack", "destination" => destination}),
    do: "Releases a message of #{destination}"

  def describe(_settings), do: "Anypoint MQ"

  @impl true
  def settings_schema do
    [
      %{
        key: "operation",
        configurable: false,
        type: :enum,
        required: true,
        values: @operations,
        description:
          "What the step does: `publish` one message, `consume` messages from a queue (a long poll), `ack` a consumed message (deletes it) or `nack` it (releases its lock, so it is delivered again)."
      },
      %{
        key: "direction",
        type: :enum,
        required: true,
        values: ~w(request response),
        description: "The side the step runs on; its section gives it."
      },
      %{
        key: "broker_url",
        type: :string,
        required: true,
        role: :template,
        secrecy: :plain,
        template_label: "broker URL",
        description:
          "The broker's REST API, `https://mq-<region>.anypoint.mulesoft.com/api/v1`. A Configuration step may set it for every step after it."
      },
      %{
        key: "organization_id",
        type: :string,
        required: true,
        role: :template,
        secrecy: :plain,
        template_label: "organization id",
        description:
          "The Anypoint organization (business group) id. A Configuration step may set it."
      },
      %{
        key: "environment_id",
        type: :string,
        required: true,
        role: :template,
        secrecy: :plain,
        template_label: "environment id",
        description: "The Anypoint environment id. A Configuration step may set it."
      },
      %{
        key: "destination",
        configurable: false,
        type: :string,
        required: true,
        role: :template,
        secrecy: :plain,
        template_label: "destination",
        description:
          "The queue (publish, consume, ack, nack) or message exchange (publish) the step works on, at most #{@max_destination} bytes."
      },
      %{
        key: "proxy_user_id",
        configurable: false,
        type: :string,
        required: true,
        description:
          "The proxy user the calls are made as: one of the tenant's, active, with \"Pipelines may act as this user\" granted. The calls carry the token of the tenant's auth profile for the broker's host."
      },
      Map.put(
        Location.schema_field(
          "source",
          "publish: the place whose value is the message body (the side's body when left out); a value that is not text is sent as JSON.",
          false
        ),
        :role,
        :location
      ),
      %{
        key: "message_id",
        configurable: false,
        type: :string,
        required: false,
        role: :template,
        secrecy: :plain,
        template_label: "message id",
        description:
          "publish: the message's id, a new UUID when left out. ack, nack (required): the id of the consumed message, `${input.item.message_id}` in a For each over a consume's messages."
      },
      %{
        key: "lock_id",
        configurable: false,
        type: :string,
        required: false,
        role: :template,
        secrecy: :plain,
        template_label: "lock id",
        description:
          "ack, nack (required): the lock the consume took on the message, `${input.item.lock_id}` in a For each over a consume's messages."
      },
      %{
        key: "message_group_id",
        configurable: false,
        type: :string,
        required: false,
        role: :template,
        secrecy: :plain,
        template_label: "message group id",
        description: "publish: the message group, for a FIFO queue."
      },
      %{
        key: "delivery_delay_ms",
        configurable: false,
        type: :integer,
        required: false,
        range: @delivery_delay_ms,
        description: "publish: how long the queue holds the message before it delivers it."
      },
      %{
        key: "properties",
        configurable: false,
        type: :list,
        required: false,
        item_label: "property",
        item: %{
          fields: [
            %{key: "name", type: :string, required: true, description: "The property's name."},
            %{
              key: "value",
              type: :string,
              required: true,
              role: :template,
              secrecy: :plain,
              description: "The property's value, a template."
            }
          ]
        },
        description:
          "publish: the message's properties, at most #{@max_properties}. A `Content-Type` property is added from the body when none is given."
      },
      %{
        key: "polling_time_ms",
        configurable: false,
        type: :integer,
        required: false,
        range: @polling_time_ms,
        description:
          "message: how long the broker waits for a message before it answers with none (default #{@default_polling_time_ms}). Cut to the step's time left."
      },
      %{
        key: "batch_size",
        configurable: false,
        type: :integer,
        required: false,
        range: @batch_size,
        description:
          "message: the most messages one poll brings (default #{@default_batch_size})."
      },
      %{
        key: "lock_ttl_ms",
        configurable: false,
        type: :integer,
        required: false,
        range: @lock_ttl_ms,
        description:
          "message: how long each message stays locked to this consumer before the queue delivers it again (default #{@default_lock_ttl_ms}). It must cover the work on a message and its ack."
      },
      %{
        key: "when_empty",
        configurable: false,
        type: :enum,
        required: false,
        values: @when_empty,
        description:
          "message: what a poll that brought no message does: `return` (default) ends the pipeline with nothing, which a trigger's run counts as empty; `continue` goes on with no messages."
      },
      %{
        key: "ack",
        configurable: false,
        type: :enum,
        required: false,
        values: @ack_modes,
        description:
          "message: `manual` (default) leaves acknowledging to later steps, so a message whose work fails is delivered again; `immediate` acknowledges the messages as they arrive (at most once)."
      },
      Targets.schema_field(
        outputs(),
        "A consume's `messages` (default), `message` and `count`; a publish's, ack's or nack's `message_id`; every operation's `status`."
      )
    ]
  end
end
