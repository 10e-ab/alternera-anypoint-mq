defmodule Alternera.Plugins.AnypointMqContractTest do
  @moduledoc """
  The Anypoint MQ step keeps the plugin contract, checked with the SDK's
  own kit and no proxy around (`cd packages/alternera_plugin_anypoint_mq &&
  mix test`): the broker calls go to the stub `Plugin.Test.stub_outbound/1`
  sets, the auth profile's token to `Plugin.Test.stub_authorization/1`'s.
  """
  use ExUnit.Case, async: true
  use Alternera.Plugin.Test.Contract

  alias Alternera.Plugin.Location
  alias Alternera.Plugin.Test, as: PluginTest
  alias Alternera.Plugins.AnypointMq
  alias Alternera.Plugins.AnypointMq.Wire

  @user "0192f0c4-0000-7000-8000-000000000001"
  @broker "https://mq-us-east-1.anypoint.mulesoft.com/api/v1"
  @base "#{@broker}/organizations/org-1/environments/env-1/destinations/orders/messages"

  @request %{
    id: "exch-1",
    method: "POST",
    host: "example.com",
    url: "http://example.com/orders",
    headers: %{"content-type" => "application/json"}
  }

  defp settings(operation, more \\ %{}) do
    Map.merge(
      %{
        "operation" => operation,
        "direction" => "request",
        "broker_url" => @broker,
        "organization_id" => "org-1",
        "environment_id" => "env-1",
        "destination" => "orders",
        "proxy_user_id" => @user
      },
      more
    )
  end

  plugin_contract(AnypointMq,
    settings: [
      %{
        "operation" => "publish",
        "broker_url" => "https://mq-us-east-1.anypoint.mulesoft.com/api/v1",
        "organization_id" => "org-1",
        "environment_id" => "env-1",
        "destination" => "orders",
        "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001",
        "direction" => "request",
        "properties" => [%{"name" => "source", "value" => "${method}"}]
      },
      %{
        "operation" => "consume",
        "destination" => "orders",
        "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001",
        "direction" => "request",
        "batch_size" => 5,
        "targets" => [%{"output" => "messages", "to" => %{"in" => "vars", "name" => "msgs"}}]
      },
      %{
        "operation" => "ack",
        "destination" => "orders",
        "proxy_user_id" => "0192f0c4-0000-7000-8000-000000000001",
        "direction" => "request",
        "message_id" => "${input.item.message_id}",
        "lock_id" => "${input.item.lock_id}"
      }
    ]
  )

  setup do
    test = self()

    PluginTest.stub_authorization(fn _context, url, _request_url ->
      send(test, {:token_for, url})
      {:ok, %{value: "bearer tok-1", profile: "mq", directives: %{}, outbound_us: 0}}
    end)

    :ok
  end

  defp stub(answer) do
    test = self()

    PluginTest.stub_outbound(fn call, _context, opts ->
      send(test, {:called, call, opts})
      answer.(call)
    end)
  end

  defp answer(status, body),
    do: {:ok, %{status: status, headers: [], body: body, exchange_id: "call-#{status}"}}

  describe "init/1" do
    test "takes each operation's own settings and refuses the others'" do
      assert {:ok, %{operation: "consume", batch_size: 1, polling_time_ms: 10_000}} =
               AnypointMq.init(settings("consume"))

      assert {:error, ["Anypoint MQ: a consume step does not take properties"]} =
               AnypointMq.init(settings("consume", %{"properties" => []}))

      assert {:error, ["Anypoint MQ: batch_size is 1 to 10"]} =
               AnypointMq.init(settings("consume", %{"batch_size" => 11}))

      assert {:error, ["Anypoint MQ: message_id is required: the message's id"]} =
               AnypointMq.init(settings("ack", %{"lock_id" => "l"}))

      assert {:error, ["Anypoint MQ: operation is required: " <> _]} =
               AnypointMq.init(Map.delete(settings("ack"), "operation"))
    end

    test "leaves the broker to a Configuration step, and checks a literal one" do
      bare = Map.drop(settings("consume"), ~w(broker_url organization_id environment_id))
      assert {:ok, %{broker_url: nil}} = AnypointMq.init(bare)

      assert {:error, ["Anypoint MQ: broker_url \"ftp://x\" is not a broker URL" <> _]} =
               AnypointMq.init(settings("consume", %{"broker_url" => "ftp://x"}))

      assert {:ok, %{broker_url: "{{MQ_BROKER}}"}} =
               AnypointMq.init(settings("consume", %{"broker_url" => "{{MQ_BROKER}}"}))
    end

    test "the broker, organization and environment are configurable; the rest is the step's" do
      configurable = Enum.map(Alternera.Plugin.configurable_fields(AnypointMq), & &1.key)
      assert Enum.sort(configurable) == ~w(broker_url environment_id organization_id)
    end
  end

  describe "publish" do
    test "sends the side's body as one message, with its content type and properties" do
      stub(fn _call -> answer(201, ~s({"messageId":"m-1","status":"successful"})) end)

      step =
        PluginTest.step!(
          AnypointMq,
          settings("publish", %{
            "message_id" => "m-1",
            "properties" => [%{"name" => "origin", "value" => "${method}"}]
          })
        )

      assert {:ok, _body, %{status: 201}, %{values: %{"message_id" => "m-1", "status" => 201}}} =
               PluginTest.run_step(
                 step,
                 :request_body,
                 ~s({"a":1}),
                 PluginTest.context(%{phase: :request_body, content_type: "application/json"})
               )

      assert_received {:called, call, opts}
      assert call.method == "PUT"
      assert call.url == "#{@base}/m-1"
      assert {"authorization", "bearer tok-1"} in call.headers
      assert opts[:as] == {:proxy_user, @user}
      assert opts[:redact_credentials?] == true

      assert %{
               "body" => ~s({"a":1}),
               "headers" => %{"messageId" => "m-1"},
               "properties" => %{"origin" => "GET", "Content-Type" => "application/json"}
             } = Jason.decode!(call.body)

      assert_received {:token_for, "#{@base}/m-1"}
    end

    test "a blank property row the editor just added is left out, the next resolved at its own place" do
      stub(fn _call -> answer(201, "") end)

      stored =
        settings("publish", %{
          "properties" => [
            %{"name" => "", "value" => ""},
            %{"name" => "origin", "value" => "${method}"}
          ]
        })

      step = PluginTest.step!(AnypointMq, stored)

      PluginTest.run_step(
        step,
        :request_body,
        "x",
        PluginTest.context(%{phase: :request_body, content_type: "text/plain"})
      )

      assert_received {:called, call, _opts}

      assert %{"origin" => "GET", "Content-Type" => "text/plain"} ==
               Jason.decode!(call.body)["properties"]

      assert {:error, ["Anypoint MQ: property 1: a property needs a name"]} =
               AnypointMq.init(
                 settings("publish", %{"properties" => [%{"name" => "", "value" => "v"}]})
               )

      assert {:error,
              ["Anypoint MQ: direction \"Request\" is not one of request, response, answer"]} =
               AnypointMq.init(settings("publish", %{"direction" => "Request"}))
    end

    test "a property's value takes no secret: the message is kept by the broker" do
      stub(fn _call -> answer(201, "") end)

      stored =
        settings("publish", %{"properties" => [%{"name" => "key", "value" => "{{secret.TOKEN}}"}]})

      step = PluginTest.step!(AnypointMq, stored)

      assert [{"{{secret.TOKEN}}", :plain}] =
               Enum.filter(AnypointMq.templates(stored), &match?({"{{secret." <> _, _}, &1))

      result =
        try do
          PluginTest.run_step(
            step,
            :request_body,
            "x",
            PluginTest.context(%{phase: :request_body})
          )
        rescue
          error -> {:raised, error}
        end

      refute match?({:ok, _, _, _}, result)
      refute_received {:called, _call, _opts}
    end

    test "a message without an id gets a new UUID, and a value that is not text goes as JSON" do
      stub(fn _call -> answer(201, "") end)

      step =
        PluginTest.step!(
          AnypointMq,
          settings("publish", %{"source" => %{"in" => "vars", "name" => "order"}})
        )

      context =
        PluginTest.context(%{
          view: %{Location.empty_view() | vars: %{"order" => %{"id" => 7}}}
        })

      assert {:cont, _request, %{values: %{"message_id" => id}}} =
               PluginTest.run_step(step, :request, @request, context)

      assert id =~ ~r/\A[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\z/
      assert_received {:called, call, _opts}

      assert %{"body" => ~s({"id":7}), "properties" => %{"Content-Type" => "application/json"}} =
               Jason.decode!(call.body)
    end

    test "a status outside 2xx fails http_status with the broker's words" do
      stub(fn _call -> answer(404, "destination not found") end)

      step =
        PluginTest.step!(
          AnypointMq,
          settings("publish", %{"source" => %{"in" => "vars", "name" => "x"}})
        )

      context = PluginTest.context(%{view: %{Location.empty_view() | vars: %{"x" => "hi"}}})

      assert {:error, "http_status", "the broker answered 404: destination not found",
              %{status: 404}} =
               PluginTest.run_step(step, :request, @request, context)
    end
  end

  describe "consume" do
    test "polls, and gives the messages as outputs with their JSON" do
      messages =
        Jason.encode!([
          %{
            "headers" => %{"messageId" => "m-1", "lockId" => "l-1", "deliveryCount" => "2"},
            "properties" => %{"Content-Type" => "application/json"},
            "body" => ~s({"order":1})
          },
          %{"headers" => %{"messageId" => "m-2", "lockId" => "l-2"}, "body" => "plain"}
        ])

      stub(fn _call -> answer(200, messages) end)

      step =
        PluginTest.step!(
          AnypointMq,
          settings("consume", %{"batch_size" => 5, "lock_ttl_ms" => 60_000})
        )

      assert {:cont, _request, %{values: outputs}} = PluginTest.run_step(step, :request, @request)

      assert %{"count" => 2, "status" => 200, "message" => %{"message_id" => "m-1"}} = outputs

      assert [
               %{
                 "message_id" => "m-1",
                 "lock_id" => "l-1",
                 "delivery_count" => 2,
                 "json" => %{"order" => 1}
               },
               %{"message_id" => "m-2", "body" => "plain"} = second
             ] = outputs["messages"]

      refute Map.has_key?(second, "json")

      assert_received {:called, %{method: "GET", url: url}, opts}
      # Room for one of the broker's 10 MB messages, escaped, whatever the batch.
      assert opts[:cap] == Wire.receive_cap()
      assert opts[:cap] > 3 * 10 * 1_048_576
      query = url |> URI.parse() |> Map.get(:query) |> URI.decode_query()
      assert query["batchSize"] == "5"
      assert query["lockTtl"] == "60000"
      # The poll is cut to the step's time left (10 s in the kit's context).
      assert String.to_integer(query["pollingTime"]) <= 8_500
    end

    test "an answer larger than the call reads fails response_too_large, naming the fix" do
      stub(fn _call ->
        {:error, "response_too_large", "the response is larger than 31539200 bytes"}
      end)

      step = PluginTest.step!(AnypointMq, settings("consume", %{"batch_size" => 10}))

      assert {:error, "response_too_large", message, _extra} =
               PluginTest.run_step(step, :request, @request)

      assert message =~ "lower batch_size"
      assert "response_too_large" in AnypointMq.raises(settings("consume"))
    end

    test "an answer with an entry that is not a message fails, and nothing is acked" do
      for stray <- [~s("stray"), ~s({"headers":{"messageId":"m-2"},"body":"y"})] do
        stub(fn _call ->
          answer(200, ~s([{"headers":{"messageId":"m-1","lockId":"l-1"},"body":"x"},#{stray}]))
        end)

        step = PluginTest.step!(AnypointMq, settings("consume", %{"ack" => "immediate"}))

        assert {:error, "invalid_response", message, %{calls: [_poll]}} =
                 PluginTest.run_step(step, :request, @request)

        assert message =~ "not a message with an id and a lock"
        assert_received {:called, %{method: "GET"}, _opts}
        refute_received {:called, %{method: "DELETE"}, _opts}
      end
    end

    test "an empty poll ends the pipeline with nothing, or goes on with none" do
      stub(fn _call -> answer(204, "") end)

      # The summary keeps the poll, for the execution to show.
      assert {:return, nil, %{operation: "consume", status: 204, calls: [%{status: 204}]}} =
               PluginTest.run_step(
                 PluginTest.step!(AnypointMq, settings("consume")),
                 :request,
                 @request
               )

      step = PluginTest.step!(AnypointMq, settings("consume", %{"when_empty" => "continue"}))

      assert {:cont, _request, %{values: %{"count" => 0, "messages" => []}}} =
               PluginTest.run_step(step, :request, @request)
    end

    test "immediate acks delete what arrived in one call" do
      body =
        Jason.encode!([%{"headers" => %{"messageId" => "m-1", "lockId" => "l-1"}, "body" => "x"}])

      stub(fn
        %{method: "GET"} -> answer(200, body)
        %{method: "DELETE"} -> answer(200, ~s([{"messageId":"m-1","status":"successful"}]))
      end)

      step = PluginTest.step!(AnypointMq, settings("consume", %{"ack" => "immediate"}))

      assert {:cont, _request, %{values: %{"count" => 1}}} =
               PluginTest.run_step(step, :request, @request)

      assert_received {:called, %{method: "GET"}, _}
      assert_received {:called, %{method: "DELETE", url: @base, body: acks}, _}
      assert Jason.decode!(acks) == [%{"messageId" => "m-1", "lockId" => "l-1"}]
    end

    test "a 401 fetches a new token and calls once more" do
      test = self()

      PluginTest.stub_authorization(fn _context, _url, _request_url ->
        token = if Process.get(:renewed), do: "bearer tok-2", else: "bearer tok-1"
        Process.put(:renewed, true)
        {:ok, %{value: token, profile: "mq", directives: %{}, outbound_us: 0}}
      end)

      stub(fn call ->
        send(test, {:auth, List.keyfind(call.headers, "authorization", 0)})

        case List.keyfind(call.headers, "authorization", 0) do
          {_, "bearer tok-1"} -> answer(401, "")
          _renewed -> answer(204, "")
        end
      end)

      assert {:return, nil, %{calls: [%{status: 401}, %{status: 204}]}} =
               PluginTest.run_step(
                 PluginTest.step!(AnypointMq, settings("consume")),
                 :request,
                 @request
               )

      assert_received {:auth, {_, "bearer tok-1"}}
      assert_received {:auth, {_, "bearer tok-2"}}
    end

    test "no auth profile for the broker fails auth_failed and sends nothing" do
      PluginTest.stub_authorization(fn _context, _url, _request_url -> {:error, "no profile"} end)
      PluginTest.stub_outbound(fn _call, _context, _opts -> flunk("a call went out") end)

      assert {:error, "auth_failed", message, _extra} =
               PluginTest.run_step(
                 PluginTest.step!(AnypointMq, settings("consume")),
                 :request,
                 @request
               )

      assert message =~ "mq-us-east-1.anypoint.mulesoft.com"
    end
  end

  describe "ack and nack" do
    defp item_context do
      PluginTest.context(%{
        view:
          %{
            Location.empty_view()
            | vars: %{}
          }
          |> Map.put(:input, %{"item" => %{"message_id" => "m 1", "lock_id" => "l-1"}})
      })
    end

    test "an ack deletes the message with its lock" do
      stub(fn _call -> answer(200, ~s({"messageId":"m 1","status":"successful"})) end)

      step =
        PluginTest.step!(
          AnypointMq,
          settings("ack", %{
            "message_id" => "${input.item.message_id}",
            "lock_id" => "${input.item.lock_id}"
          })
        )

      assert {:cont, _request, %{values: %{"message_id" => "m 1"}}} =
               PluginTest.run_step(step, :request, @request, item_context())

      assert_received {:called, %{method: "DELETE", url: url, body: body}, _}
      assert url == "#{@base}/m%201"
      assert Jason.decode!(body) == %{"lockId" => "l-1"}
    end

    test "a nack deletes the lock; a failure answer fails mq_failure" do
      stub(fn _call -> answer(200, ~s({"status":"failure","statusMessage":"lock expired"})) end)

      step =
        PluginTest.step!(
          AnypointMq,
          settings("nack", %{"message_id" => "m-1", "lock_id" => "l-1"})
        )

      assert {:error, "mq_failure", message, %{status: 200}} =
               PluginTest.run_step(step, :request, @request)

      assert message =~ "lock expired"
      assert_received {:called, %{method: "DELETE", url: url}, _}
      assert url == "#{@base}/m-1/locks/l-1"
    end
  end

  test "a preview says what it would call and sends nothing" do
    PluginTest.stub_outbound(fn _call, _context, _opts -> flunk("a preview sent the call") end)
    step = PluginTest.step!(AnypointMq, settings("consume"))

    assert {:cont, _request,
            %{summary: %{would_call: "GET " <> url, fingerprint: "hmac-sha256:" <> _}}} =
             PluginTest.run_step(step, :request, @request, PluginTest.context(%{dry_run?: true}))

    assert String.starts_with?(url, @base)
  end
end
