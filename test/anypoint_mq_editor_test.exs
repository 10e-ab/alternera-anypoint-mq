defmodule Alternera.Plugins.AnypointMqEditorTest do
  # The editor without a LiveView around it: rendered with
  # `render_component/2`, and its storing of what is chosen through
  # `handle_event/3` on a bare socket, reading back its settings.
  use ExUnit.Case, async: true

  import Phoenix.LiveViewTest, only: [render_component: 2]

  alias Alternera.Plugins.AnypointMq
  alias Alternera.Plugins.AnypointMq.Editor

  @prefix "p"
  @user "0192f0c4-0000-7000-8000-000000000001"
  @consume %{
    "operation" => "consume",
    "direction" => "request",
    "destination" => "orders",
    "proxy_user_id" => @user,
    "targets" => [
      %{"output" => "messages", "to" => %{"in" => "vars", "name" => "msgs"}},
      %{"output" => "status", "to" => %{"in" => "vars", "name" => "st"}}
    ]
  }

  defp html(settings) do
    render_component(Editor,
      id: "mq-1",
      prefix: @prefix,
      settings: settings,
      node_key: "mq-1",
      notify: %Phoenix.LiveComponent.CID{cid: 1}
    )
  end

  defp socket(settings) do
    %Phoenix.LiveView.Socket{
      assigns: %{
        __changed__: %{},
        prefix: @prefix,
        settings: settings,
        notify: %Phoenix.LiveComponent.CID{cid: 1},
        node_key: "mq-1"
      }
    }
  end

  describe "render" do
    test "each operation renders its own fields" do
      for operation <- AnypointMq.operations() do
        html = html(Map.put(@consume, "operation", operation))
        assert html =~ ~s(data-step-editor="anypoint_mq")
        assert html =~ ~s(id="#{@prefix}-mq-operation-#{operation}")
      end

      consume = html(@consume)
      assert consume =~ ~s(id="#{@prefix}-f-batch_size")
      assert consume =~ "#{@prefix}-mq-trigger-note"
      refute consume =~ "#{@prefix}-mq-lock-id"

      ack = html(%{@consume | "operation" => "ack"} |> Map.delete("targets"))
      assert ack =~ "#{@prefix}-mq-lock-id"
      refute ack =~ "#{@prefix}-f-batch_size"
    end

    test "a step with no settings yet renders" do
      assert html(%{}) =~ ~s(data-step-editor="anypoint_mq")
    end
  end

  describe "errors at their fields" do
    test "the plugin's own errors show at the field they are keyed at" do
      settings =
        @consume
        |> Map.put("batch_size", 11)
        |> Map.put("destination", String.duplicate("q", 128))

      html =
        render_component(Editor,
          id: "mq-1",
          prefix: @prefix,
          settings: settings,
          node_key: "mq-1",
          notify: %Phoenix.LiveComponent.CID{cid: 1},
          errors: ["the save refused the settings"]
        )

      assert html =~ ~s(id="#{@prefix}-f-batch_size-error")
      assert html =~ "Batch_size must be a whole number from 1 to 10"

      # The host's keyed errors win over the plugin's own.
      error = Alternera.Plugin.SettingError.new(["destination"], "destination is taken")

      html =
        render_component(Editor,
          id: "mq-1",
          prefix: @prefix,
          settings: @consume,
          node_key: "mq-1",
          notify: %Phoenix.LiveComponent.CID{cid: 1},
          errors: ["destination is taken"],
          setting_errors: [error]
        )

      assert html =~ "Destination is taken"
      refute html =~ "-f-batch_size-error"
    end
  end

  describe "a field the schema draws" do
    test "stores a whole number, keeps what is not one as typed, and clears to the default" do
      change = fn settings, value ->
        name = "#{@prefix}-f"

        {:noreply, socket} =
          Editor.handle_event(
            "change",
            %{"_target" => [name, "batch_size"], name => %{"batch_size" => value}},
            socket(settings)
          )

        socket.assigns.settings
      end

      assert change.(@consume, "5")["batch_size"] == 5
      assert change.(@consume, "five")["batch_size"] == "five"
      refute Map.has_key?(change.(Map.put(@consume, "batch_size", 5), ""), "batch_size")
      # The default is left out of the settings.
      refute Map.has_key?(change.(Map.put(@consume, "batch_size", 5), "1"), "batch_size")
    end

    test "an event while read only, or one the editor does not know, changes nothing" do
      read_only = put_in(socket(@consume).assigns[:read_only], true)
      assert {:noreply, ^read_only} = Editor.handle_event("add_property", %{}, read_only)

      plain = socket(@consume)
      assert {:noreply, ^plain} = Editor.handle_event("no_such_event", %{}, plain)
    end
  end

  describe "switching the operation" do
    test "keeps only the To rows of the new operation's outputs, which init/1 then takes" do
      {:noreply, socket} =
        Editor.handle_event("operation", %{"choice" => "ack"}, socket(@consume))

      settings = socket.assigns.settings
      assert Enum.map(settings["targets"], & &1["output"]) == ["status"]
      assert settings["message_id"] == "${input.item.message_id}"
      assert {:ok, %{operation: "ack"}} = AnypointMq.init(settings)
    end
  end
end
