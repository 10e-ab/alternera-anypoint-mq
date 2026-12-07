defmodule Alternera.Plugins.AnypointMqSourceTest do
  @moduledoc """
  The Anypoint MQ queue as a message source (`AnypointMq.Source`), checked
  with the SDK's source contract and a stub that plays the broker
  (`Plugin.Test.stub_outbound/1`); the auth profile's token comes from
  `Plugin.Test.stub_authorization/1`.
  """
  use ExUnit.Case, async: true
  use Alternera.Plugin.Test.Contract

  alias Alternera.Plugin.Provisional.Source, as: Contract
  alias Alternera.Plugin.Test, as: PluginTest
  alias Alternera.Plugins.AnypointMq
  alias Alternera.Plugins.AnypointMq.Source
  alias Alternera.Plugins.AnypointMq.Wire

  @broker "https://mq-us-east-1.anypoint.mulesoft.com/api/v1"
  @messages "#{@broker}/organizations/org-1/environments/env-1/destinations/orders/messages"

  @settings %{
    "broker_url" => @broker,
    "organization_id" => "org-1",
    "environment_id" => "env-1",
    "destination" => "orders"
  }

  source_contract(Source,
    plugin: AnypointMq,
    settings: [
      @settings,
      %{
        "broker_url" => "{{MQ_BROKER}}",
        "organization_id" => "{{MQ_ORG}}",
        "environment_id" => "{{MQ_ENV}}",
        "destination" => "orders"
      }
    ],
    broker: :broker
  )

  @doc false
  def broker(state) do
    token()
    PluginTest.stub_outbound(fn call, _context, _opts -> mq(state, call) end)
    {@settings, %{}}
  end

  defp token(value \\ fn -> "bearer tok-1" end) do
    PluginTest.stub_authorization(fn _context, _url, _request_url ->
      {:ok, %{value: value.(), profile: "mq", directives: %{}, outbound_us: 0}}
    end)
  end

  # The broker as the contract's three states need it.
  defp mq(:failing, _call), do: {:error, "connection", "the broker is away"}
  defp mq(:messages, %{method: "GET"}), do: answer(200, [raw("m1", "l1"), raw("m2", "l2")])
  defp mq(_state, %{method: "GET"}), do: answer(204, "")
  defp mq(_state, call), do: answer(200, all_successful(call))

  defp all_successful(call) do
    for entry <- Jason.decode!(call.body),
        do: %{
          "messageId" => entry["messageId"],
          "lockId" => entry["lockId"],
          "status" => "successful"
        }
  end

  defp raw(id, lock, headers \\ %{}) do
    %{
      "headers" =>
        Map.merge(
          %{
            "messageId" => id,
            "lockId" => lock,
            "deliveryCount" => "2",
            "created" => "Sat, 1 Jan 2022 02:08:22 GMT"
          },
          headers
        ),
      "properties" => %{"source" => "erp", "priority" => 3, "Content-Type" => "application/json"},
      "body" => ~s({"order": "#{id}"})
    }
  end

  defp answer(status, ""), do: {:ok, %{status: status, headers: [], body: "", exchange_id: nil}}

  defp answer(status, json),
    do: {:ok, %{status: status, headers: [], body: Jason.encode!(json), exchange_id: nil}}

  # A session over a stub that tells the test of each call and answers with `answer`.
  defp open(answer, settings \\ @settings) do
    test = self()
    token()

    PluginTest.stub_outbound(fn call, context, opts ->
      send(test, {:called, call, context, opts})
      answer.(call)
    end)

    {:ok, opts} = Contract.init(Source, settings)
    {:ok, session} = Source.open(opts, PluginTest.source_context(Source))
    session
  end

  defp handle(id), do: %{"message_id" => id, "lock_id" => "lock-" <> id}

  describe "settings" do
    test "every one is required" do
      assert {:error, messages} = Contract.init(Source, %{})
      assert Enum.any?(messages, &(&1 =~ "broker_url is required"))
      assert Enum.any?(messages, &(&1 =~ "organization_id is required"))
      assert Enum.any?(messages, &(&1 =~ "environment_id is required"))
      assert Enum.any?(messages, &(&1 =~ "destination is required"))
    end

    test "a broker URL that is no URL is refused, one a variable fills is checked when it opens" do
      assert {:error, [message]} =
               Contract.init(Source, Map.put(@settings, "broker_url", "mq-us-east-1"))

      assert message =~ "is not a broker URL"

      assert {:ok, opts} = Contract.init(Source, Map.put(@settings, "broker_url", "{{BROKER}}"))

      assert {:error, "invalid_config", message} =
               Source.open(%{opts | broker_url: "nope"}, PluginTest.source_context(Source))

      assert message =~ "is not a broker URL"

      # A variable the tenant has not set stays in the value as written.
      assert {:error, "invalid_config", "broker_url holds a tenant variable that is not set"} =
               Source.open(opts, PluginTest.source_context(Source))
    end

    test "a segment a variable filled is trimmed, and refused when it filled nothing" do
      {:ok, opts} = Contract.init(Source, @settings)

      assert {:ok, %{messages: messages}} =
               Source.open(
                 %{opts | environment_id: " env-1\n"},
                 PluginTest.source_context(Source)
               )

      assert messages == @messages

      assert {:error, "invalid_config", "environment_id is empty once its variables are filled"} =
               Source.open(%{opts | environment_id: "  "}, PluginTest.source_context(Source))
    end

    test "a path segment over 256 bytes is refused" do
      long = String.duplicate("x", 257)

      assert {:error, ["destination must be text of 1 to 256 bytes"]} =
               Contract.init(Source, Map.put(@settings, "destination", long))
    end

    test "the broker's own limits are its capabilities" do
      {:ok, opts} = Contract.init(Source, @settings)

      assert Source.capabilities(opts) == %{
               max_batch: 10,
               max_wait_ms: 20_000,
               max_hold_ms: 43_200_000,
               extend_hold: true
             }

      assert {:ok, %{extend_hold: true}} = Contract.capabilities(Source, opts)
    end

    test "the plugin offers it" do
      assert Contract.of(AnypointMq) == {:ok, Source}
    end
  end

  describe "receive/4" do
    test "asks for the free slots, the wait and the lock, with the token, as the proxy user" do
      session = open(fn _call -> answer(204, "") end)
      assert Source.receive(session, 4, 20_000, 30_001) == {:ok, []}

      assert_receive {:called, call, context, opts}
      assert call.method == "GET"
      [path, query] = String.split(call.url, "?")
      assert path == @messages

      assert URI.decode_query(query) == %{
               "batchSize" => "4",
               "pollingTime" => "20000",
               "lockTtl" => "30001"
             }

      assert {"authorization", "bearer tok-1"} = List.keyfind(call.headers, "authorization", 0)
      assert opts[:as] == {:proxy_user, context.proxy_user_id}
      assert opts[:redact_credentials?] == true
      assert opts[:timeout_ms] == 25_000
      # Room for one of the broker's 10 MB messages, escaped, whatever the batch.
      assert opts[:cap] == Wire.receive_cap()
      assert opts[:cap] > 3 * 10 * 1_048_576
    end

    test "keeps each ask within the broker's limits" do
      session = open(fn _call -> answer(204, "") end)
      assert {:ok, []} = Source.receive(session, 50, 60_000, 100_000_000)

      assert_receive {:called, call, _context, _opts}

      assert %{"batchSize" => "10", "pollingTime" => "20000", "lockTtl" => "43200000"} =
               call.url |> URI.parse() |> Map.fetch!(:query) |> URI.decode_query()
    end

    test "makes each message the contract's" do
      session = open(fn _call -> answer(200, [raw("m1", "l1")]) end)

      assert {:ok, [message]} = Source.receive(session, 10, 0, 30_000)

      assert message == %{
               id: "m1",
               handle: %{"message_id" => "m1", "lock_id" => "l1"},
               body: ~s({"order": "m1"}),
               attributes: %{
                 "source" => "erp",
                 "priority" => "3",
                 "Content-Type" => "application/json"
               },
               receive_count: 2,
               sent_at: ~U[2022-01-01 02:08:22Z]
             }

      assert {:ok, _message} = Contract.check_message(message)
    end

    test "an empty answer is none; a status outside 2xx is http_status; a broken answer invalid_response" do
      session = open(fn _call -> answer(200, "") end)
      assert {:ok, []} = Source.receive(session, 1, 0, 30_000)

      session = open(fn _call -> answer(403, %{"message" => "no"}) end)

      assert {:error, "http_status", "the broker answered a receive 403: " <> _} =
               Source.receive(session, 1, 0, 30_000)

      session = open(fn _call -> answer(200, [%{"body" => "x"}]) end)
      assert {:error, "invalid_response", _message} = Source.receive(session, 1, 0, 30_000)
    end

    test "a 401 drops the token and calls once more with a new one" do
      tokens = :counters.new(1, [])

      token(fn ->
        :counters.add(tokens, 1, 1)
        "bearer tok-#{:counters.get(tokens, 1)}"
      end)

      test = self()

      PluginTest.stub_outbound(fn call, _context, _opts ->
        {"authorization", value} = List.keyfind(call.headers, "authorization", 0)
        send(test, {:called_with, value})
        if value == "bearer tok-1", do: answer(401, ""), else: answer(204, "")
      end)

      {:ok, opts} = Contract.init(Source, @settings)
      {:ok, session} = Source.open(opts, PluginTest.source_context(Source))

      assert {:ok, []} = Source.receive(session, 1, 0, 30_000)
      assert_receive {:called_with, "bearer tok-1"}
      assert_receive {:called_with, "bearer tok-2"}
    end

    test "no token is auth_failed and sends nothing" do
      test = self()

      PluginTest.stub_authorization(fn _context, _url, _request_url ->
        {:error, "no enabled auth profile applies to https://mq-us-east-1.anypoint.mulesoft.com"}
      end)

      PluginTest.stub_outbound(fn _call, _context, _opts ->
        send(test, :called)
        answer(204, "")
      end)

      {:ok, opts} = Contract.init(Source, @settings)
      {:ok, session} = Source.open(opts, PluginTest.source_context(Source))

      assert {:error, "auth_failed", message} = Source.receive(session, 1, 0, 30_000)
      assert message =~ "/authorize"
      refute_received :called
    end
  end

  describe "settle/2" do
    test "acks delete, a delay sets the lock's time to live, retry now and reject release, ten a call" do
      session = open(fn call -> answer(200, all_successful(call)) end)
      acks = for n <- 1..11, do: {handle("a#{n}"), :ack}

      others = [
        {handle("d1"), {:retry, 1_500}},
        {handle("d2"), {:retry, 100_000_000}},
        {handle("n1"), {:retry, 0}},
        {handle("r1"), :reject}
      ]

      assert {:ok, answers} = Source.settle(session, acks ++ others)
      assert Enum.map(answers, &elem(&1, 0)) == Enum.map(acks ++ others, &elem(&1, 0))
      assert Enum.all?(answers, &(elem(&1, 1) == :ok))

      calls = collect_calls()
      acked = for {"DELETE", @messages, rows} <- calls, do: rows
      assert Enum.map(acked, &length/1) == [10, 1]
      assert %{"messageId" => "a1", "lockId" => "lock-a1"} = hd(hd(acked))

      assert [{"PATCH", _url, changes}] =
               Enum.filter(calls, &match?({"PATCH", _url, _rows}, &1))

      assert Enum.map(changes, &{&1["messageId"], &1["ttl"]}) == [{"d1", 2}, {"d2", 43_200}]

      assert [{"DELETE", released_url, released}] =
               Enum.filter(calls, &match?({"DELETE", @messages <> "/locks", _rows}, &1))

      assert released_url == @messages <> "/locks"
      assert Enum.map(released, & &1["messageId"]) == ["n1", "r1"]
    end

    test "an entry the broker refuses answers mq_failure; the others are settled" do
      session =
        open(fn _call ->
          answer(200, [
            %{"messageId" => "h1", "status" => "successful"},
            %{"messageId" => "h2", "status" => "failure", "statusMessage" => "lock expired"}
          ])
        end)

      assert {:ok, [{_h1, :ok}, {_h2, {:error, "mq_failure", message}}]} =
               Source.settle(session, [
                 {handle("h1"), {:retry, 5_000}},
                 {handle("h2"), {:retry, 5_000}}
               ])

      assert message =~ "lock expired"
    end

    test "one status for the whole batch settles every entry alike" do
      session =
        open(fn _call ->
          answer(200, %{"messageId" => "h1", "status" => "failure", "statusMessage" => "gone"})
        end)

      assert {:ok, [{_h1, {:error, "mq_failure", m1}}, {_h2, {:error, "mq_failure", m2}}]} =
               Source.settle(session, [{handle("h1"), :ack}, {handle("h2"), :ack}])

      assert m1 == m2 and m1 =~ "gone"

      session = open(fn _call -> answer(200, %{"status" => "successful"}) end)

      assert {:ok, [{_h1, :ok}, {_h2, :ok}]} =
               Source.settle(session, [{handle("h1"), :ack}, {handle("h2"), :ack}])
    end

    test "an entry is settled only where the answer says so" do
      # A list that leaves one out, names one with no status, or names a
      # failure for another: each unnamed entry is not vouched for.
      session =
        open(fn _call ->
          answer(200, [
            %{"messageId" => "h1", "status" => "successful"},
            %{"messageId" => "h3"},
            "ok"
          ])
        end)

      assert {:ok,
              [
                {_h1, :ok},
                {_h2, {:error, "invalid_response", left_out}},
                {_h3, {:error, "invalid_response", no_status}}
              ]} =
               Source.settle(session, [
                 {handle("h1"), :ack},
                 {handle("h2"), :ack},
                 {handle("h3"), :ack}
               ])

      assert left_out =~ "does not name it settled"
      assert no_status =~ "does not name it settled"

      session =
        open(fn _call -> answer(200, [%{"messageId" => "h1", "status" => "failure"}]) end)

      assert {:ok,
              [{_h1, {:error, "mq_failure", _}}, {_h2, {:error, "invalid_response", message}}]} =
               Source.settle(session, [{handle("h1"), :ack}, {handle("h2"), :ack}])

      assert message =~ "does not name it settled"

      # An empty 2xx, or one status that is no success, vouches for nothing.
      for empty <- [
            fn _call -> answer(200, "") end,
            fn _call -> answer(204, "") end,
            fn _call -> answer(200, %{"statusMessage" => "done"}) end
          ] do
        session = open(empty)

        assert {:ok,
                [{_h1, {:error, "invalid_response", _}}, {_h2, {:error, "invalid_response", _}}]} =
                 Source.settle(session, [{handle("h1"), {:retry, 0}}, {handle("h2"), :ack}])
      end
    end

    test "an entry is matched by its lock too: one message held under two locks" do
      answer = [
        %{
          "messageId" => "h1",
          "lockId" => "old",
          "status" => "failure",
          "statusMessage" => "lock lapsed"
        },
        %{"messageId" => "h1", "lockId" => "lock-h1", "status" => "successful"}
      ]

      session = open(fn _call -> answer(200, answer) end)
      stale = %{"message_id" => "h1", "lock_id" => "old"}

      assert {:ok, [{_h1, :ok}, {^stale, {:error, "mq_failure", message}}]} =
               Source.settle(session, [{handle("h1"), :ack}, {stale, :ack}])

      assert message =~ "lock lapsed"
    end

    test "a call that fails answers its failure for each of its handles" do
      session = open(fn _call -> {:error, "timeout", "no answer"} end)

      assert {:ok,
              [
                {_h1, {:error, "timeout", "no answer"}},
                {_h2, {:error, "timeout", "no answer"}}
              ]} = Source.settle(session, [{handle("h1"), :ack}, {handle("h2"), :ack}])
    end
  end

  describe "extend/2" do
    test "sets each lock's time to live to the new hold, in seconds rounded up, ten a call" do
      session = open(fn call -> answer(200, all_successful(call)) end)
      holds = for n <- 1..11, do: {handle("e#{n}"), 1_500}
      holds = holds ++ [{handle("long"), 100_000_000}]

      assert {:ok, answers} = Source.extend(session, holds)
      assert Enum.map(answers, &elem(&1, 0)) == Enum.map(holds, &elem(&1, 0))
      assert Enum.all?(answers, &(elem(&1, 1) == :ok))

      calls = collect_calls()
      assert Enum.all?(calls, &match?({"PATCH", _url, _rows}, &1))
      assert [{_, url, first}, {_, _, second}] = calls
      assert url == @messages <> "/locks"
      assert length(first) == 10

      assert %{"messageId" => "e1", "lockId" => "lock-e1", "ttl" => 2} = hd(first)

      assert List.last(second) == %{
               "messageId" => "long",
               "lockId" => "lock-long",
               "ttl" => 43_200
             }
    end

    test "a lock the broker refuses answers mq_failure; one it does not name is not extended" do
      session =
        open(fn _call ->
          answer(200, [
            %{"messageId" => "h1", "lockId" => "lock-h1", "status" => "successful"},
            %{
              "messageId" => "h2",
              "lockId" => "lock-h2",
              "status" => "failure",
              "statusMessage" => "lock not found"
            }
          ])
        end)

      assert {:ok,
              [
                {_h1, :ok},
                {_h2, {:error, "mq_failure", refused}},
                {_h3, {:error, "invalid_response", _}}
              ]} =
               Source.extend(session, [
                 {handle("h1"), 60_000},
                 {handle("h2"), 60_000},
                 {handle("h3"), 60_000}
               ])

      assert refused =~ "lock not found"

      session = open(fn _call -> {:error, "timeout", "no answer"} end)

      assert {:ok, [{_h1, {:error, "timeout", "no answer"}}]} =
               Source.extend(session, [{handle("h1"), 60_000}])
    end
  end

  describe "sent_at/1" do
    test "reads an HTTP date or epoch milliseconds, else nil" do
      assert Source.sent_at("Sat, 1 Jan 2022 02:08:22 GMT") == ~U[2022-01-01 02:08:22Z]

      assert Source.sent_at("1794700000000") ==
               DateTime.from_unix!(1_794_700_000_000, :millisecond)

      assert Source.sent_at(1_794_700_000_000) ==
               DateTime.from_unix!(1_794_700_000_000, :millisecond)

      assert Source.sent_at("yesterday") == nil
      assert Source.sent_at("Sat, 31 Feb 2022 02:08:22 GMT") == nil
      assert Source.sent_at(nil) == nil
    end
  end

  describe "Wire.body_text/1" do
    test "a body the broker sent as a value is its JSON; none is empty" do
      assert Alternera.Plugins.AnypointMq.Wire.body_text("text") == "text"
      assert Alternera.Plugins.AnypointMq.Wire.body_text(%{"a" => 1}) == ~s({"a":1})
      assert Alternera.Plugins.AnypointMq.Wire.body_text(nil) == ""
    end
  end

  describe "empty_receive?/2" do
    @messages "https://mq.example.com/api/v1/organizations/o/environments/e/destinations/q/messages"

    test "a receive answered 204, nothing or an empty list is empty" do
      get = %{method: "GET", url: @messages <> "?pollingTime=20000", headers: []}

      assert Source.empty_receive?(get, %{status: 204, headers: [], body: ""})
      assert Source.empty_receive?(get, %{status: 200, headers: [], body: ""})
      assert Source.empty_receive?(get, %{status: 200, headers: [], body: "[]"})
    end

    test "a receive with messages, a failed one and a settle call are not" do
      get = %{method: "GET", url: @messages, headers: []}

      refute Source.empty_receive?(get, %{status: 200, headers: [], body: ~s([{"body":"x"}])})
      refute Source.empty_receive?(get, %{status: 503, headers: [], body: ""})
      refute Source.empty_receive?(get, %{status: 200, headers: [], body: nil})

      ack = %{method: "DELETE", url: @messages, headers: []}
      refute Source.empty_receive?(ack, %{status: 204, headers: [], body: ""})
    end
  end

  # Every call the stub was told of, as `{method, url, rows}`.
  defp collect_calls(acc \\ []) do
    receive do
      {:called, call, _context, _opts} ->
        collect_calls([{call.method, call.url, Jason.decode!(call.body)} | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end
end
