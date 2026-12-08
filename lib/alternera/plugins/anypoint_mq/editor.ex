defmodule Alternera.Plugins.AnypointMq.Editor do
  @moduledoc """
  Editor for an Anypoint MQ step's settings (`Alternera.Plugins.AnypointMq`),
  on the editor contract (`Alternera.Plugin.Editor`):

    * **Operation**, a segmented Publish / Consume / Ack / Nack. Switching
      drops the settings of the other operations, so the save never sees a
      key the new one does not take; Ack and Nack start with the message
      and lock of a For each's item (`${input.item.message_id}`,
      `${input.item.lock_id}`).
    * **Broker URL**, **Organization id** and **Environment id**: blank
      leaves them to a Configuration step (`Editor.ByMatch`).
    * **Destination** and **Proxy user** (`granted_proxy_users`).
    * Publish: **Body** (`source`, `Editor.LocationPicker`, the side's body
      by default), **Message id**, **Message group id**, **Delivery delay**
      and **Properties** rows.
    * Consume: **Polling time**, **Batch size**, **Lock time**, **When no
      message comes** and **Acknowledge**, with a note that a consume
      trigger reads a queue itself and a continuous one runs this step.
    * Ack and Nack: **Message id** and **Lock id**.
    * **To** (`targets`), the `TargetList` of the operation's own outputs
      (`AnypointMq.operation_outputs/1`); switching the operation drops
      the rows of outputs the new one does not produce.

  The number fields are drawn from the schema
  (`Alternera.Plugin.Editor.Default.field/1`); the others are the editor's
  own, for the template suggestions, the From Configuration fields, the
  labelled choices and the property rows. A text field is stored trimmed
  and left out when blank, a number as an integer when it is one and as
  typed otherwise, so the save refuses it by name. Each field shows its
  error from the keyed `setting_errors` (else the plugin's own
  `Settings.errors/2` while `errors` holds a refusal). `use
  Alternera.Plugin.Editor` brings `update/2`'s props, the read-only guard,
  the unknown-event catch-all and `put_settings/2`.
  """
  use Alternera.Plugin.Editor

  import Alternera.Plugin.Editor.SuggestInput, only: [suggest_input: 1]

  alias Alternera.Plugin.Editor.ByMatch
  alias Alternera.Plugin.Editor.Default
  alias Alternera.Plugin.Editor.LocationPicker
  alias Alternera.Plugin.Editor.RowErrors
  alias Alternera.Plugin.Editor.TargetList
  alias Alternera.Plugin.Editor.TemplateSuggestions
  alias Alternera.Plugin.Settings
  alias Alternera.Plugins.AnypointMq

  @input_class "alternera-input-sm w-full font-mono"
  @row_input_class "alternera-input-sm w-full"
  @select_class "alternera-input-sm"

  @operations [
    {"publish", "Publish"},
    {"consume", "Consume"},
    {"ack", "Ack"},
    {"nack", "Nack"}
  ]

  # The editor's own text fields, by the input's suffix: the setting.
  @fields %{
    "broker-url" => "broker_url",
    "organization-id" => "organization_id",
    "environment-id" => "environment_id",
    "destination" => "destination",
    "message-id" => "message_id",
    "lock-id" => "lock_id",
    "message-group-id" => "message_group_id"
  }

  # The fields `Default.field/1` draws.
  @schema_drawn ~w(delivery_delay_ms polling_time_ms batch_size lock_ttl_ms)

  @item_message_id "${input.item.message_id}"
  @item_lock_id "${input.item.lock_id}"

  @impl true
  def update(assigns, socket) do
    {:ok,
     socket
     |> update_props(assigns)
     |> assign_new(:configured, fn -> %{} end)
     |> assign_new(:json_paths, fn -> %{} end)
     |> assign_new(:name_hints, fn -> %{} end)
     |> assign_new(:steps_before, fn -> [] end)
     |> assign_new(:granted_proxy_users, fn -> [] end)}
  end

  @impl true
  def handle_event("operation", %{"choice" => operation}, socket)
      when operation in ["publish", "consume", "ack", "nack"] do
    {:noreply, put_settings(socket, switch(settings(socket.assigns.settings), operation))}
  end

  # A segmented choice that leaves its default out of the settings.
  def handle_event("choose", %{"field" => field, "choice" => value}, socket)
      when field in ["when_empty", "ack"] do
    settings = settings(socket.assigns.settings)

    if value == AnypointMq.defaults()[field],
      do: {:noreply, put_settings(socket, Map.delete(settings, field))},
      else: {:noreply, put_settings(socket, Map.put(settings, field, value))}
  end

  def handle_event("change", %{"_target" => [name | _]} = params, socket) do
    %{prefix: prefix, settings: raw} = socket.assigns
    settings = settings(raw)

    case Default.changed(params, prefix, settings, AnypointMq.settings_schema()) do
      {:ok, settings} -> {:noreply, put_settings(socket, settings)}
      :error -> {:noreply, own_change(socket, settings, name, Map.get(params, name))}
    end
  end

  def handle_event("location", params, socket) do
    %{prefix: prefix, settings: raw} = socket.assigns
    settings = settings(raw)

    case LocationPicker.changed(params, prefix, settings, side(settings)) do
      {:ok, settings} -> {:noreply, put_settings(socket, settings)}
      :error -> ignored(socket, "a location change", params)
    end
  end

  def handle_event("add_property", _params, socket) do
    settings = settings(socket.assigns.settings)
    rows = Map.get(settings, "properties", []) ++ [%{"name" => "", "value" => ""}]
    {:noreply, put_settings(socket, Map.put(settings, "properties", rows))}
  end

  def handle_event("remove_property", %{"row" => row}, socket) do
    settings = settings(socket.assigns.settings)
    rows = Map.get(settings, "properties", [])

    case Integer.parse(to_string(row)) do
      {at, ""} when at >= 0 and at < length(rows) ->
        {:noreply, put_settings(socket, put_properties(settings, List.delete_at(rows, at)))}

      _other ->
        ignored(socket, "remove_property", %{"row" => row})
    end
  end

  def handle_event("targets", params, socket) do
    %{prefix: prefix, settings: raw} = socket.assigns
    settings = settings(raw)

    case TargetList.changed(params, prefix, rows(settings), side(settings), outputs(settings)) do
      {:ok, rows} -> {:noreply, put_settings(socket, put_rows(settings, rows))}
      :error -> ignored(socket, "a To row change", params)
    end
  end

  def handle_event("add_target", _params, socket) do
    settings = settings(socket.assigns.settings)
    rows = TargetList.add(rows(settings), outputs(settings))
    {:noreply, put_settings(socket, put_rows(settings, rows))}
  end

  def handle_event("remove_target", %{"row" => row}, socket) do
    settings = settings(socket.assigns.settings)

    case TargetList.remove(rows(settings), row) do
      {:ok, rows} -> {:noreply, put_settings(socket, put_rows(settings, rows))}
      :error -> ignored(socket, "remove_target", %{"row" => row})
    end
  end

  # An input of the editor's own (not one `Default.field/1` drew).
  defp own_change(socket, settings, name, value) when is_binary(value) do
    case field(name, socket.assigns.prefix) do
      {:field, key} ->
        put_settings(socket, put_text(settings, key, value))

      {:proxy_user, _} ->
        put_settings(socket, put_text(settings, "proxy_user_id", value))

      {:property, row, part} ->
        put_settings(socket, put_property(settings, row, part, value))

      :unknown ->
        elem(ignored(socket, "a change", %{name => value}), 1)
    end
  end

  defp own_change(socket, _settings, name, value),
    do: elem(ignored(socket, "a change", %{name => value}), 1)

  defp ignored(socket, what, params) do
    Logger.warning("AnypointMq.Editor ignored #{what}: #{inspect(Map.keys(params))}")
    {:noreply, socket}
  end

  # What an input's name says it edits.
  defp field(name, prefix) do
    case String.replace_prefix(name, prefix <> "-mq-", "") do
      "proxy-user" ->
        {:proxy_user, nil}

      "property-" <> rest ->
        with [row, part] when part in ["name", "value"] <- String.split(rest, "-", parts: 2),
             {at, ""} <- Integer.parse(row) do
          {:property, at, part}
        else
          _other -> :unknown
        end

      suffix ->
        case Map.fetch(@fields, suffix) do
          {:ok, field} -> {:field, field}
          :error -> :unknown
        end
    end
  end

  # The settings of `operation`: the common ones kept, the others' dropped.
  # An ack or nack names the message a For each hands it, whatever id a
  # publish named: a publish's id is the one it sends, not one it received.
  defp switch(settings, operation) do
    keep =
      ~w(direction broker_url organization_id environment_id destination proxy_user_id targets) ++
        AnypointMq.operation_keys(operation)

    settings
    |> Map.take(keep)
    |> Map.put("operation", operation)
    |> keep_rows(operation)
    |> then(fn switched ->
      if operation in ["ack", "nack"] do
        from_settle? = operation(settings) in ["ack", "nack"]

        switched
        |> then(&if(from_settle?, do: &1, else: Map.put(&1, "message_id", @item_message_id)))
        |> Map.put_new("lock_id", @item_lock_id)
      else
        switched
      end
    end)
  end

  defp put_property(settings, row, part, value) do
    rows = Map.get(settings, "properties", [])

    if row < length(rows),
      do: Map.put(settings, "properties", List.update_at(rows, row, &Map.put(&1, part, value))),
      else: settings
  end

  defp put_properties(settings, []), do: Map.delete(settings, "properties")
  defp put_properties(settings, rows), do: Map.put(settings, "properties", rows)

  defp settings(settings) when is_map(settings),
    do: Map.new(settings, fn {key, value} -> {to_string(key), value} end)

  defp settings(_settings), do: %{}

  defp rows(settings), do: TargetList.rows(settings, outputs(settings))

  # The outputs the step's operation produces: the To rows offer only
  # these (`AnypointMq.operation_outputs/1`).
  defp outputs(settings), do: AnypointMq.operation_outputs(operation(settings))

  # The To rows of an output `operation` produces; the others would be
  # refused on save (`AnypointMq.init/1`).
  defp keep_rows(%{"targets" => rows} = settings, operation) when is_list(rows) do
    names = MapSet.new(AnypointMq.operation_outputs(operation), & &1.name)

    case Enum.filter(rows, &(is_map(&1) and MapSet.member?(names, &1["output"]))) do
      [] -> Map.delete(settings, "targets")
      kept -> Map.put(settings, "targets", kept)
    end
  end

  defp keep_rows(settings, _operation), do: settings

  defp put_rows(settings, []), do: Map.delete(settings, "targets")
  defp put_rows(settings, rows), do: Map.put(settings, "targets", rows)

  defp side(%{"direction" => "response"}), do: "response"
  defp side(%{"direction" => "answer"}), do: "answer"
  defp side(_settings), do: "request"

  defp operation(%{"operation" => operation}) when is_binary(operation), do: operation
  defp operation(_settings), do: "publish"

  defp text(nil), do: ""
  defp text(value) when is_binary(value), do: value
  defp text(value), do: to_string(value)

  defp proxy_user_options(users, selected) do
    options = Enum.map(users || [], &{&1.display_name, to_string(&1.id)})

    # A stored user no longer granted stays shown, so the save names it.
    if is_binary(selected) and selected != "" and
         not Enum.any?(options, &(elem(&1, 1) == selected)),
       do: options ++ [{"#{selected} (not granted)", selected}],
       else: options
  end

  # The step's errors by key: the host's, else the plugin's own over the
  # settings while the save refused them.
  defp keyed(%{setting_errors: [_ | _] = errors}, _settings), do: errors

  defp keyed(%{errors: [_ | _]}, settings) do
    Settings.errors(AnypointMq, settings)
  rescue
    # The plugin's own checks failing is no reason to lose the editor.
    _error -> []
  end

  defp keyed(_assigns, _settings), do: []

  # Each property row's errors, with the row they are in.
  defp property_errors(keyed) do
    for %{key: ["properties", row | _]} = error <- keyed,
        is_integer(row),
        do: "Property #{row + 1}: #{RowErrors.field_text(error)}"
  end

  defp error_at(keyed, path) do
    case RowErrors.at(keyed, path) do
      nil -> nil
      error -> RowErrors.field_text(error)
    end
  end

  # A schema field as `Default.field/1` draws it here: its help without the
  # operation it belongs to, which the section already says.
  defp drawn_fields do
    for %{key: key} = field <- AnypointMq.settings_schema(), key in @schema_drawn, into: %{} do
      {key, Map.update(field, :description, "", &String.replace(&1, ~r/^[a-z, ]+: /, ""))}
    end
  end

  @impl true
  def render(assigns) do
    # The From Configuration fields' context (`ByMatch.context/3`).
    assigns =
      assign(
        assigns,
        :by_match,
        ByMatch.context(AnypointMq, assigns[:configured], assigns[:settings])
      )

    settings = settings(assigns.settings)
    operation = operation(settings)
    keyed = keyed(assigns, settings)

    assigns =
      assign(assigns,
        values: settings,
        keyed: keyed,
        drawn: drawn_fields(),
        operation: operation,
        operations: @operations,
        side: side(settings),
        rows: rows(settings),
        outputs: outputs(settings),
        properties: Map.get(settings, "properties", []),
        when_empty: Map.get(settings, "when_empty", "return"),
        ack: Map.get(settings, "ack", "manual"),
        proxy_users:
          proxy_user_options(assigns.granted_proxy_users, Map.get(settings, "proxy_user_id")),
        templates: TemplateSuggestions.for_step(assigns),
        location_hints:
          LocationPicker.hints(assigns.name_hints || %{}, assigns.json_paths || %{}),
        input_class: @input_class,
        row_input_class: @row_input_class,
        select_class: @select_class
      )

    ~H"""
    <div id={@id} data-step-editor="anypoint_mq" class="group/code">
      <.section_toggle id={@id} editing={assigns[:editing_in]}>Configuration</.section_toggle>
      <div id={"#{@id}-content"} class="mt-2 space-y-3 group-data-[collapsed]/code:hidden">
        <div id={"#{@prefix}-mq-operation"}>
          <span
            id={"#{@prefix}-mq-operation-label"}
            class="block text-xs font-medium text-gray-700 dark:text-gray-300"
          >
            Operation
          </span>
          <div
            class="alternera-segmented mt-1"
            role="radiogroup"
            aria-labelledby={"#{@prefix}-mq-operation-label"}
          >
            <button
              :for={{value, label} <- @operations}
              type="button"
              id={"#{@prefix}-mq-operation-#{value}"}
              role="radio"
              aria-checked={to_string(@operation == value)}
              phx-click="operation"
              phx-value-choice={value}
              phx-target={@myself}
              disabled={@read_only}
              class="alternera-segment px-3"
            >
              {label}
            </button>
          </div>
          <p id={"#{@prefix}-mq-operation-help"} class="mt-1 text-xs text-gray-500 dark:text-gray-300">
            {operation_help(@operation)}
          </p>
        </div>

        <.callout
          :if={@operation == "consume"}
          kind={:info}
          size={:sm}
          id={"#{@prefix}-mq-trigger-note"}
        >
          <:title>Run it from a trigger</:title>
          A source trigger (Pipelines → Triggers, a Source trigger, source Anypoint MQ) reads this queue itself: it runs a pipeline once per message and acks each one the pipeline answers with a 2xx, so the pipeline needs no consume step. A consume step suits a pipeline a continuous trigger runs, with a For each over its messages that does the work and acks each one; give that trigger a timeout longer than the polling time plus the work.
        </.callout>

        <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
          <.text_field
            prefix={@prefix}
            field="broker-url"
            error={error_at(@keyed, ["broker_url"])}
            label="Broker URL"
            value={@values["broker_url"]}
            {ByMatch.field(@by_match, "broker_url", example: "https://mq-us-east-1.anypoint.mulesoft.com/api/v1")}
            suggestions={nil}
            read_only={@read_only}
            target={@myself}
            class="md:col-span-3"
          />
          <.text_field
            prefix={@prefix}
            field="organization-id"
            error={error_at(@keyed, ["organization_id"])}
            label="Organization id"
            value={@values["organization_id"]}
            {ByMatch.field(@by_match, "organization_id", example: "{{MQ_ORGANIZATION}}")}
            suggestions={nil}
            read_only={@read_only}
            target={@myself}
          />
          <.text_field
            prefix={@prefix}
            field="environment-id"
            error={error_at(@keyed, ["environment_id"])}
            label="Environment id"
            value={@values["environment_id"]}
            {ByMatch.field(@by_match, "environment_id", example: "{{MQ_ENVIRONMENT}}")}
            suggestions={nil}
            read_only={@read_only}
            target={@myself}
          />
          <.text_field
            prefix={@prefix}
            field="destination"
            error={error_at(@keyed, ["destination"])}
            label={if(@operation == "publish", do: "Queue or exchange", else: "Queue")}
            value={@values["destination"]}
            placeholder="orders"
            suggestions={@templates}
            read_only={@read_only}
            target={@myself}
          />
        </div>
        <ByMatch.note
          id={"#{@prefix}-mq-broker-note"}
          plugin={AnypointMq}
          key="broker_url"
          value={@values["broker_url"]}
        />

        <div>
          <label
            for={"#{@prefix}-mq-proxy-user"}
            class="block text-xs font-medium text-gray-700 dark:text-gray-300"
          >
            Proxy user
          </label>
          <select
            id={"#{@prefix}-mq-proxy-user"}
            name={"#{@prefix}-mq-proxy-user"}
            phx-change="change"
            phx-target={@myself}
            disabled={@read_only}
            class={[@select_class, "mt-1 w-full"]}
          >
            <option value="">Choose a proxy user...</option>
            {Phoenix.HTML.Form.options_for_select(@proxy_users, @values["proxy_user_id"])}
          </select>
          <p
            id={"#{@prefix}-mq-proxy-user-help"}
            class="mt-1 text-xs text-gray-500 dark:text-gray-300"
          >
            The calls go out as this user, with the token of the tenant's auth profile for the broker's host: an OAuth2 client credentials profile whose token URL is the broker URL's /authorize.
          </p>
          <p
            :if={error_at(@keyed, ["proxy_user_id"])}
            role="alert"
            class="mt-1 text-xs font-medium text-red-700 dark:text-red-300"
          >
            {error_at(@keyed, ["proxy_user_id"])}
          </p>
          <p
            :if={@granted_proxy_users == []}
            id={"#{@prefix}-mq-no-proxy-users"}
            role="note"
            class="mt-1 text-xs text-amber-700 dark:text-amber-300"
          >
            No proxy user may be acted as yet: a tenant admin grants "Pipelines may act as this user" on a proxy user (Tenant → Proxy users).
          </p>
        </div>

        <div :if={@operation == "publish"} id={"#{@prefix}-mq-publish"} class="space-y-3">
          <LocationPicker.grid id={"#{@prefix}-locations"}>
            <LocationPicker.picker
              prefix={@prefix}
              role="source"
              label="Body"
              error={LocationPicker.error_for(@errors, "source", @keyed, ["source"])}
              side={@side}
              settings={@values}
              hints={@location_hints}
              target={@myself}
              input_class={@row_input_class}
              steps_before={@steps_before}
            />
          </LocationPicker.grid>
          <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
            <.text_field
              prefix={@prefix}
              field="message-id"
              error={error_at(@keyed, ["message_id"])}
              label="Message id"
              value={@values["message_id"]}
              placeholder="a new UUID"
              suggestions={@templates}
              read_only={@read_only}
              target={@myself}
            />
            <.text_field
              prefix={@prefix}
              field="message-group-id"
              error={error_at(@keyed, ["message_group_id"])}
              label="Message group id"
              value={@values["message_group_id"]}
              placeholder="none (FIFO queues)"
              suggestions={@templates}
              read_only={@read_only}
              target={@myself}
            />
            <Default.field
              field={@drawn["delivery_delay_ms"]}
              path={["delivery_delay_ms"]}
              settings={@values}
              prefix={@prefix}
              setting_errors={@keyed}
              errors={@errors}
              read_only={@read_only}
              target={@myself}
            />
          </div>
          <div id={"#{@prefix}-mq-properties"}>
            <div class="flex items-center justify-between">
              <span class="text-xs font-medium text-gray-700 dark:text-gray-300">Properties</span>
              <button
                type="button"
                id={"#{@prefix}-mq-add-property"}
                phx-click="add_property"
                phx-target={@myself}
                disabled={@read_only}
                class="alternera-btn alternera-btn-outline alternera-btn-xs"
              >
                <.icon name="hero-plus" class="h-3 w-3" /> Add property
              </button>
            </div>
            <p :if={@properties == []} class="mt-1 text-xs text-gray-500 dark:text-gray-300">
              None. A Content-Type property is added from the body when it has one.
            </p>
            <div
              :for={{property, row} <- Enum.with_index(@properties)}
              id={"#{@prefix}-mq-property-#{row}"}
              class="mt-1 flex items-center gap-2"
            >
              <input
                type="text"
                id={"#{@prefix}-mq-property-#{row}-name"}
                name={"#{@prefix}-mq-property-#{row}-name"}
                value={text(property["name"])}
                placeholder="Name"
                aria-label={"Property #{row + 1} name"}
                phx-change="change"
                phx-debounce="300"
                phx-target={@myself}
                disabled={@read_only}
                class={[@row_input_class, "font-mono flex-1 min-w-0"]}
              />
              <.suggest_input
                id={"#{@prefix}-mq-property-#{row}-value"}
                name={"#{@prefix}-mq-property-#{row}-value"}
                value={text(property["value"])}
                mode="template"
                suggestions={@templates}
                placeholder="Value"
                aria-label={"Property #{row + 1} value"}
                phx-change="change"
                phx-debounce="300"
                phx-target={@myself}
                disabled={@read_only}
                class={[@row_input_class, "font-mono"]}
                wrapper_class="flex-1 min-w-0"
              />
              <button
                type="button"
                id={"#{@prefix}-mq-property-#{row}-remove"}
                phx-click="remove_property"
                phx-value-row={row}
                phx-target={@myself}
                disabled={@read_only}
                aria-label={"Remove property #{row + 1}"}
                class="alternera-icon-btn"
              >
                <.icon name="hero-trash" class="h-3 w-3" />
              </button>
            </div>
            <p
              :for={error <- property_errors(@keyed)}
              role="alert"
              class="mt-1 text-xs font-medium text-red-700 dark:text-red-300"
            >
              {error}
            </p>
          </div>
        </div>

        <div :if={@operation == "consume"} id={"#{@prefix}-mq-consume"} class="space-y-3">
          <div class="grid grid-cols-1 md:grid-cols-3 gap-3">
            <Default.field
              field={@drawn["polling_time_ms"]}
              path={["polling_time_ms"]}
              settings={@values}
              prefix={@prefix}
              setting_errors={@keyed}
              errors={@errors}
              read_only={@read_only}
              target={@myself}
            />
            <Default.field
              field={@drawn["batch_size"]}
              path={["batch_size"]}
              settings={@values}
              prefix={@prefix}
              setting_errors={@keyed}
              errors={@errors}
              read_only={@read_only}
              target={@myself}
            />
            <Default.field
              field={@drawn["lock_ttl_ms"]}
              path={["lock_ttl_ms"]}
              settings={@values}
              prefix={@prefix}
              setting_errors={@keyed}
              errors={@errors}
              read_only={@read_only}
              target={@myself}
            />
          </div>
          <.choice
            prefix={@prefix}
            field="when_empty"
            label="When no message comes"
            value={@when_empty}
            choices={[{"return", "End the run"}, {"continue", "Go on"}]}
            help={
              if(@when_empty == "return",
                do: "The pipeline ends with nothing: a trigger counts the run as empty.",
                else: "The steps after it run with no messages (Count 0)."
              )
            }
            read_only={@read_only}
            target={@myself}
          />
          <.choice
            prefix={@prefix}
            field="ack"
            label="Acknowledge"
            value={@ack}
            choices={[{"manual", "With an Ack step"}, {"immediate", "On arrival"}]}
            help={
              if(@ack == "manual",
                do:
                  "An Ack step acks each message once its work is done; one that is not acked is delivered again when its lock runs out.",
                else:
                  "Every message is acked as it arrives: one whose work fails is lost (at most once)."
              )
            }
            read_only={@read_only}
            target={@myself}
          />
        </div>

        <div
          :if={@operation in ["ack", "nack"]}
          id={"#{@prefix}-mq-settle"}
          class="grid grid-cols-1 md:grid-cols-2 gap-3"
        >
          <.text_field
            prefix={@prefix}
            field="message-id"
            error={error_at(@keyed, ["message_id"])}
            label="Message id"
            value={@values["message_id"]}
            placeholder="${input.item.message_id}"
            suggestions={@templates}
            read_only={@read_only}
            target={@myself}
          />
          <.text_field
            prefix={@prefix}
            field="lock-id"
            error={error_at(@keyed, ["lock_id"])}
            label="Lock id"
            value={@values["lock_id"]}
            placeholder="${input.item.lock_id}"
            suggestions={@templates}
            read_only={@read_only}
            target={@myself}
          />
        </div>

        <TargetList.list
          prefix={@prefix}
          rows={@rows}
          outputs={@outputs}
          side={@side}
          errors={@errors}
          setting_errors={@keyed}
          hints={@location_hints}
          target={@myself}
          input_class={@row_input_class}
          select_class={@select_class}
        />
      </div>
    </div>
    """
  end

  defp operation_help("publish"),
    do: "Sends the body as one message to a queue or a message exchange."

  defp operation_help("consume"),
    do:
      "Waits for messages on a queue and locks them for this consumer; its Messages output holds them."

  defp operation_help("ack"),
    do: "Acknowledges a consumed message: the queue deletes it."

  defp operation_help("nack"),
    do: "Releases a consumed message's lock: the queue delivers it again."

  attr :prefix, :string, required: true
  attr :field, :string, required: true
  attr :label, :string, required: true
  attr :value, :any, required: true
  attr :placeholder, :string, default: nil

  attr :title, :string,
    default: nil,
    doc: "the hover of a From Configuration field (`ByMatch.title/3`)"

  attr :suggestions, :any, required: true
  attr :read_only, :boolean, required: true
  attr :target, :any, required: true
  attr :class, :string, default: nil
  attr :error, :string, default: nil

  defp text_field(assigns) do
    ~H"""
    <div class={@class}>
      <label
        for={"#{@prefix}-mq-#{@field}"}
        class="block text-xs font-medium text-gray-700 dark:text-gray-300"
      >
        {@label}
      </label>
      <.suggest_input
        id={"#{@prefix}-mq-#{@field}"}
        name={"#{@prefix}-mq-#{@field}"}
        value={text(@value)}
        mode="template"
        suggestions={@suggestions}
        placeholder={@placeholder}
        title={@title}
        spellcheck="false"
        phx-change="change"
        phx-debounce="300"
        phx-target={@target}
        disabled={@read_only}
        class={["alternera-input-sm w-full font-mono", @error && "alternera-input-error"]}
        wrapper_class="mt-1"
      />
      <p :if={@error} role="alert" class="mt-1 text-xs font-medium text-red-700 dark:text-red-300">
        {@error}
      </p>
    </div>
    """
  end

  attr :prefix, :string, required: true
  attr :field, :string, required: true
  attr :label, :string, required: true
  attr :value, :string, required: true
  attr :choices, :list, required: true
  attr :help, :string, required: true
  attr :read_only, :boolean, required: true
  attr :target, :any, required: true

  defp choice(assigns) do
    ~H"""
    <div id={"#{@prefix}-mq-#{@field}"}>
      <span
        id={"#{@prefix}-mq-#{@field}-label"}
        class="block text-xs font-medium text-gray-700 dark:text-gray-300"
      >
        {@label}
      </span>
      <div
        class="alternera-segmented mt-1"
        role="radiogroup"
        aria-labelledby={"#{@prefix}-mq-#{@field}-label"}
      >
        <button
          :for={{value, label} <- @choices}
          type="button"
          id={"#{@prefix}-mq-#{@field}-#{value}"}
          role="radio"
          aria-checked={to_string(@value == value)}
          phx-click="choose"
          phx-value-field={@field}
          phx-value-choice={value}
          phx-target={@target}
          disabled={@read_only}
          class="alternera-segment px-3"
        >
          {label}
        </button>
      </div>
      <p class="mt-1 text-xs text-gray-500 dark:text-gray-300">{@help}</p>
    </div>
    """
  end
end
