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
      (at most once), and the step goes on with those the broker acked,
      failing only when it refused them all; the default, `"manual"`,
      leaves that to later steps;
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
  parses as JSON; a message with no body (`null`) has an empty one.
  A To row takes only the operation's own outputs
  (`operation_outputs/1`).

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
    exchange: true,
    settings: :cast

  @behaviour Alternera.Plugin.Provisional.Editing

  alias Alternera.Plugin.Location
  alias Alternera.Plugin.SettingError
  alias Alternera.Plugin.Settings
  alias Alternera.Plugin.Targets
  alias Alternera.Plugins.AnypointMq.Broker

  @operations ~w(publish consume ack nack)
  @when_empty ~w(return continue)
  @ack_modes ~w(manual immediate)

  # The keys each operation takes beside the common ones. The schema lists
  # them all; `settings_opts/1` refuses another operation's.
  @by_operation %{
    "publish" => ~w(source message_id message_group_id delivery_delay_ms properties),
    "consume" => ~w(polling_time_ms batch_size lock_ttl_ms when_empty ack),
    "ack" => ~w(message_id lock_id),
    "nack" => ~w(message_id lock_id)
  }
  @operation_keys @by_operation |> Map.values() |> List.flatten() |> Enum.uniq()
  @outputs_by_operation %{
    "publish" => ~w(message_id status),
    "consume" => ~w(messages message count status),
    "ack" => ~w(message_id status),
    "nack" => ~w(message_id status)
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
  @uuid "\\A[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\\z"

  @doc "The queue as a message source, for a source trigger (`AnypointMq.Source`)."
  @spec source() :: module()
  def source, do: Alternera.Plugins.AnypointMq.Source

  @doc "The operations a step does."
  @spec operations() :: [String.t()]
  def operations, do: @operations

  @doc "The settings keys `operation` takes beside the common ones."
  @spec operation_keys(String.t()) :: [String.t()]
  def operation_keys(operation), do: Map.get(@by_operation, operation, [])

  @doc """
  The outputs `operation` produces: a To row of another output `init/1`
  refuses it, and the editor offers only these. An unknown operation has
  all of them.
  """
  @spec operation_outputs(String.t() | nil) :: [Alternera.Plugin.output()]
  def operation_outputs(operation) do
    case Map.fetch(@outputs_by_operation, operation) do
      {:ok, names} -> Enum.filter(outputs(), &(&1.name in names))
      :error -> outputs()
    end
  end

  @doc "The schema's defaults, by key: a consume step's."
  @spec defaults() :: %{String.t() => term()}
  def defaults,
    do: for(%{key: key, default: value} <- settings_schema(), into: %{}, do: {key, value})

  ## Settings

  # The schema has checked types, enums, ranges, lengths, the UUID, the
  # direction, the source and the To rows (`Settings.cast/3`). What it
  # cannot say: which keys and outputs belong to the operation, what an
  # ack or nack requires, a literal broker URL, a literal destination's
  # length, and the properties' blank rows and names.
  @impl true
  def settings_opts(%Settings{values: values, raw: raw} = cast) do
    operation = values["operation"]

    errors =
      other_operations_keys(raw, operation) ++
        settle_ids(operation, values) ++
        broker_url_error(values["broker_url"]) ++
        destination_error(values["destination"]) ++
        property_errors(operation, Settings.rows(cast, ["properties"])) ++
        target_errors(raw, cast, operation)

    if errors == [] do
      {:ok,
       Map.merge(operation_opts(operation, cast), %{
         operation: operation,
         direction: cast.direction,
         broker_url: values["broker_url"],
         organization_id: blank_nil(values["organization_id"]),
         environment_id: blank_nil(values["environment_id"]),
         destination: values["destination"],
         proxy_user_id: String.downcase(values["proxy_user_id"]),
         targets: cast.targets
       })}
    else
      {:error, errors}
    end
  end

  defp other_operations_keys(raw, operation) do
    for key <- Map.keys(raw),
        key in @operation_keys,
        key not in operation_keys(operation),
        do: SettingError.new([key], "#{key} is not a setting of a #{operation} step")
  end

  defp settle_ids(operation, values) when operation in ~w(ack nack) do
    for key <- ~w(message_id lock_id),
        blank_nil(values[key]) == nil,
        do: SettingError.new([key], "#{key} is required", rule: :required)
  end

  defp settle_ids(_operation, _values), do: []

  # A literal is checked here; one with a reference when it is resolved.
  defp broker_url_error(url) when is_binary(url) do
    with false <- template?(url),
         {:error, message} <- Broker.check_url(url) do
      [SettingError.new(["broker_url"], message)]
    else
      _template_or_url -> []
    end
  end

  defp broker_url_error(_absent), do: []

  defp destination_error(destination) when is_binary(destination) do
    if not template?(destination) and byte_size(destination) > @max_destination,
      do: [
        SettingError.new(["destination"], "destination must be at most #{@max_destination} bytes")
      ],
      else: []
  end

  defp destination_error(_absent), do: []

  # A row with neither a name nor a value is one the editor just added, and
  # is left out; any other needs a name no earlier row has. Each row is
  # `{row, stored_index}` (`Settings.rows/2`), so an error is keyed at the
  # row's stored place even when a lenient load left an earlier row out.
  defp property_errors("publish", rows) do
    rows
    |> Enum.reject(fn {row, _index} -> blank_property?(row) end)
    |> Enum.reduce({[], MapSet.new()}, fn {row, index}, {errors, seen} ->
      name = row["name"]

      cond do
        name == "" ->
          {[SettingError.new(["properties", index, "name"], "name is required") | errors], seen}

        MapSet.member?(seen, name) ->
          error =
            SettingError.new(["properties", index, "name"], "name #{name} is given twice")

          {[error | errors], seen}

        true ->
          {errors, MapSet.put(seen, name)}
      end
    end)
    |> elem(0)
    |> Enum.reverse()
  end

  defp property_errors(_operation, _rows), do: []

  defp blank_property?(row), do: row["name"] == "" and row["value"] == ""

  # A To row of an output the operation does not produce, keyed at its
  # stored place.
  defp target_errors(raw, %Settings{targets: rows} = cast, operation) when is_list(rows) do
    names = MapSet.new(operation_outputs(operation), & &1.name)
    indexes = for {_row, index} <- Settings.rows(cast, ["targets"]), do: index

    for {%{output: output}, place} <- Enum.with_index(rows),
        index = Enum.at(indexes, place, place),
        not MapSet.member?(names, output) do
      key = if Map.has_key?(raw, "targets"), do: ["targets", index, "output"], else: ["target"]

      SettingError.new(key, "a #{operation} step has no output #{output}", role: :targets)
    end
  end

  defp target_errors(_raw, _cast, _operation), do: []

  defp operation_opts("publish", %Settings{values: values} = cast) do
    %{
      source: Map.get(cast.locations, ["source"]) || own_body(cast.direction),
      message_id: blank_nil(values["message_id"]),
      message_group_id: blank_nil(values["message_group_id"]),
      delivery_delay_ms: values["delivery_delay_ms"],
      properties: properties(cast)
    }
  end

  defp operation_opts("consume", %Settings{values: values}) do
    %{
      polling_time_ms: values["polling_time_ms"],
      batch_size: values["batch_size"],
      lock_ttl_ms: values["lock_ttl_ms"],
      when_empty: String.to_existing_atom(values["when_empty"]),
      ack: String.to_existing_atom(values["ack"])
    }
  end

  defp operation_opts(_ack_or_nack, %Settings{values: values}),
    do: %{message_id: values["message_id"], lock_id: values["lock_id"]}

  # Left out, the source is the side's own body: the request's in Before
  # and an Implementation, the response's in After.
  defp own_body(direction),
    do: %{in: Location.own_body(Location.phase_side(direction)), path: nil}

  # Each property as `{name, value, index}`, `index` its place in the
  # stored list, which its value's template is resolved at. A lenient load
  # keeps only the valid rows, so the index comes from `Settings.rows/2`.
  defp properties(cast) do
    for {row, index} <- Settings.rows(cast, ["properties"]),
        not blank_property?(row),
        do: {row["name"], row["value"], index}
  end

  defp blank_nil(nil), do: nil

  defp blank_nil(text) when is_binary(text) do
    case String.trim(text) do
      "" -> nil
      _text -> text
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
        label: "Operation",
        description:
          "What the step does: `publish` one message, `consume` messages from a queue (a long poll), `ack` a consumed message (deletes it) or `nack` it (releases its lock, so it is delivered again)."
      },
      %{
        key: "direction",
        type: :direction,
        required: true,
        allows: [:request, :response, :answer],
        description:
          "The side the step runs on; its section gives it: `request` (Before), `response` (After) or `answer` (an Implementation of own steps, which reads the request and writes the response it makes)."
      },
      %{
        key: "broker_url",
        type: :string,
        required: true,
        role: :template,
        secrecy: :plain,
        template_label: "broker URL",
        trim: true,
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
        trim: true,
        max_length: @max_id,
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
        trim: true,
        max_length: @max_id,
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
        trim: true,
        min_length: 1,
        description:
          "The queue (publish, consume, ack, nack) or message exchange (publish) the step works on, at most #{@max_destination} bytes."
      },
      %{
        key: "proxy_user_id",
        configurable: false,
        type: :string,
        required: true,
        trim: true,
        pattern: @uuid,
        description:
          "The proxy user the calls are made as: one of the tenant's, active, with \"Pipelines may act as this user\" granted. The calls carry the token of the tenant's auth profile for the broker's host."
      },
      Location.schema_field(
        "source",
        "publish: the place whose value is the message body (the side's body when left out); a value that is not text is sent as JSON.",
        required: false,
        role: :location
      ),
      %{
        key: "message_id",
        configurable: false,
        type: :string,
        required: false,
        role: :template,
        secrecy: :plain,
        template_label: "message id",
        trim: true,
        max_length: @max_id,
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
        trim: true,
        max_length: @max_id,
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
        trim: true,
        max_length: @max_id,
        description: "publish: the message group, for a FIFO queue."
      },
      %{
        key: "delivery_delay_ms",
        configurable: false,
        type: :integer,
        required: false,
        range: @delivery_delay_ms,
        label: "Delivery delay (ms)",
        description: "publish: how long the queue holds the message before it delivers it."
      },
      %{
        key: "properties",
        configurable: false,
        type: :list,
        required: false,
        max_items: @max_properties,
        item_label: "property",
        item: %{
          fields: [
            %{
              key: "name",
              type: :string,
              required: true,
              trim: true,
              max_length: @max_id,
              description: "The property's name."
            },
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
        default: @default_polling_time_ms,
        label: "Polling time (ms)",
        description:
          "consume: how long the broker waits for a message before it answers with none (default #{@default_polling_time_ms}). Cut to the step's time left."
      },
      %{
        key: "batch_size",
        configurable: false,
        type: :integer,
        required: false,
        range: @batch_size,
        default: @default_batch_size,
        label: "Batch size",
        description:
          "consume: the most messages one poll brings (default #{@default_batch_size})."
      },
      %{
        key: "lock_ttl_ms",
        configurable: false,
        type: :integer,
        required: false,
        range: @lock_ttl_ms,
        default: @default_lock_ttl_ms,
        label: "Lock time (ms)",
        description:
          "consume: how long each message stays locked to this consumer before the queue delivers it again (default #{@default_lock_ttl_ms}). It must cover the work on a message and its ack."
      },
      %{
        key: "when_empty",
        configurable: false,
        type: :enum,
        required: false,
        values: @when_empty,
        default: "return",
        description:
          "consume: what a poll that brought no message does: `return` (default) ends the pipeline with nothing, which a trigger's run counts as empty; `continue` goes on with no messages."
      },
      %{
        key: "ack",
        configurable: false,
        type: :enum,
        required: false,
        values: @ack_modes,
        default: "manual",
        description:
          "consume: `manual` (default) leaves acknowledging to later steps, so a message whose work fails is delivered again; `immediate` acknowledges the messages as they arrive (at most once)."
      },
      Targets.schema_field(
        outputs(),
        "Only the operation's own: a consume's `messages` (default), `message` and `count`; a publish's, ack's or nack's `message_id`; every operation's `status`."
      )
    ]
  end
end
