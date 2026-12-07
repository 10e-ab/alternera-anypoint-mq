defmodule Alternera.Plugins.AnypointMq.Wire do
  @moduledoc """
  What the Anypoint MQ step (`AnypointMq.Broker`) and the Anypoint MQ
  source (`AnypointMq.Source`) share about the broker's REST API: the
  broker URL's check, a path segment's encoding and limit, the token of the
  tenant's auth profile for a call (`Plugin.Provisional.Credentials`), and
  reading and decoding the broker's answers.
  """

  alias Alternera.Plugin.Body
  alias Alternera.Plugin.Provisional.Credentials
  alias Alternera.Plugin.Provisional.Outbound

  @shown_error_chars 300
  @max_segment 256
  # The broker's largest message, 10 MB, as MiB to be safe.
  @max_message_bytes 10 * 1_048_576
  # A receive's answer holding one of the broker's largest messages: its
  # text escaped in the JSON (a `"` or `\` doubles, a character written as
  # `\uXXXX` triples), its headers and properties' names, and the
  # answer's own JSON around it.
  @receive_cap 3 * @max_message_bytes + 16_384 + 65_536

  @doc """
  `url` as a broker URL: `http` or `https`, a host, no query or fragment,
  without a trailing `/`; `{:error, message}` otherwise.
  """
  @spec check_url(String.t()) :: {:ok, String.t()} | {:error, String.t()}
  def check_url(url) when is_binary(url) do
    case URI.parse(String.trim(url)) do
      %URI{scheme: scheme, host: host, query: nil, fragment: nil} = uri
      when scheme in ["http", "https"] and is_binary(host) and host != "" ->
        {:ok, uri |> URI.to_string() |> String.trim_trailing("/")}

      _other ->
        {:error,
         "broker_url #{inspect(url)} is not a broker URL, such as https://mq-us-east-1.anypoint.mulesoft.com/api/v1"}
    end
  end

  @doc """
  The most bytes of a receive's answer a call reads (`Outbound.call/3`'s
  `cap`), whatever the batch: room for one of the broker's largest
  messages, escaped, about 30 MiB, more than the 16 MiB default
  (`Outbound.max_response_bytes/0`). A batch whose answer is larger fails
  `response_too_large`: a source trigger then asks for fewer messages,
  a consume step's author lowers its `batch_size`. Sized for the batch
  instead, ten messages would be read whole at about 300 MiB.
  """
  @spec receive_cap() :: pos_integer()
  def receive_cap, do: max(@receive_cap, Outbound.max_response_bytes())

  @doc "The longest a value that goes into the URL as one path segment may be, in bytes."
  @spec max_segment() :: pos_integer()
  def max_segment, do: @max_segment

  @doc "`value` as one URL path segment."
  @spec encode(String.t()) :: String.t()
  def encode(value), do: URI.encode(value, &URI.char_unreserved?/1)

  @doc """
  The `Authorization` value of the tenant's auth profile for a call to
  `url` (`Credentials.for_call/3`), `renew` the value a first call was
  answered `401` with (nil for a first call): `{:ok, value, outbound_us}`,
  or `{:error, message, outbound_us}` naming what to set up.
  """
  @spec token(map(), String.t(), String.t() | nil) ::
          {:ok, String.t(), non_neg_integer()} | {:error, String.t(), non_neg_integer()}
  def token(context, url, renew) do
    case Credentials.for_call(context, url, renew: renew) do
      {:ok, %{value: value, outbound_us: us}} ->
        {:ok, value, us}

      {:error, message} ->
        {:error,
         "no auth profile token for #{host(url)}: #{message}. An OAuth2 client credentials profile for the broker's host, its token URL the broker's /authorize, gives one",
         0}

      {:error, message, us} ->
        {:error, "the auth profile's token for #{host(url)} could not be had: #{message}", us}
    end
  end

  defp host(url), do: URI.parse(url).host || url

  @doc "An answer's body read whole and released."
  @spec read_body(term()) :: binary()
  def read_body(body) do
    body |> Body.wrap() |> Body.read()
  after
    Body.release(body)
  end

  @doc """
  An answer's text as JSON: `{:ok, nil}` when empty, `{:error, message}`
  (a fragment after "the broker's answer to …") when it is not JSON.
  """
  @spec decode(binary()) :: {:ok, term()} | {:error, String.t()}
  def decode(""), do: {:ok, nil}

  def decode(body) when is_binary(body) do
    case Jason.decode(body) do
      {:ok, value} -> {:ok, value}
      {:error, _reason} -> {:error, "is not JSON#{shown(body)}"}
    end
  end

  @doc "The start of an answer's text for a message, after a `: `; empty when there is none."
  @spec shown(term()) :: String.t()
  def shown(body) when is_binary(body) and body != "" do
    text =
      if String.valid?(body), do: String.slice(body, 0, @shown_error_chars), else: "(not text)"

    ": " <> text
  end

  def shown(_body), do: ""

  @doc """
  Whether a received entry can be settled: an object whose `headers` carry
  its `messageId` and its `lockId`.
  """
  @spec settleable?(term()) :: boolean()
  def settleable?(%{"headers" => %{"messageId" => id, "lockId" => lock}})
      when is_binary(id) and id != "" and is_binary(lock) and lock != "",
      do: true

  def settleable?(_entry), do: false

  @doc """
  A received message's body as text: the JSON of one the broker sent as a
  value; empty when it sent none (`null` or no `body`), as a message with
  no payload is, not the text `null`, which a later step would read as a
  JSON document.
  """
  @spec body_text(term()) :: binary()
  def body_text(nil), do: ""
  def body_text(body) when is_binary(body), do: body
  def body_text(body), do: Jason.encode!(body)

  @doc "A map's keys as text; an empty map for anything else."
  @spec stringy(term()) :: map()
  def stringy(%{} = map), do: Map.new(map, fn {key, value} -> {to_string(key), value} end)
  def stringy(_other), do: %{}

  @doc "An integer, or one written as text; nil otherwise."
  @spec integer(term()) :: integer() | nil
  def integer(value) when is_integer(value), do: value

  def integer(value) when is_binary(value) do
    case Integer.parse(value) do
      {number, ""} -> number
      _other -> nil
    end
  end

  def integer(_value), do: nil
end
