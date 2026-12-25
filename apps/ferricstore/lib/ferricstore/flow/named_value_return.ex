defmodule Ferricstore.Flow.NamedValueReturn do
  @moduledoc false

  # Which named values an answer carries: none asked for (nil), all of them, or
  # the ones named. With a limit, a larger value is left out and only its size
  # comes back (`Ferricstore.Flow.ValueHydration`).

  import Ferricstore.Flow.Options, only: [optional_non_neg_integer: 3]

  @type names :: nil | :all | [binary()]
  @type t :: names() | {:limited, names(), non_neg_integer()}

  @spec options(keyword()) :: {:ok, t()} | {:error, binary()}
  def options(opts) do
    with {:ok, names} <- names(opts),
         {:ok, max_bytes} <- max_bytes(opts) do
      if is_nil(max_bytes) or names in [nil, []],
        do: {:ok, names},
        else: {:ok, {:limited, names, max_bytes}}
    end
  end

  @doc "The options that ask for the same values again."
  @spec to_opts(t()) :: keyword()
  def to_opts(nil), do: []
  def to_opts({:limited, names, max_bytes}), do: to_opts(names) ++ [value_max_bytes: max_bytes]
  def to_opts(:all), do: [values: true]
  def to_opts(names) when is_list(names), do: [values: names]

  defp max_bytes(opts) do
    if is_nil(Keyword.get(opts, :value_max_bytes)),
      do: {:ok, nil},
      else: optional_non_neg_integer(opts, :value_max_bytes, 0)
  end

  defp names(opts) do
    case Keyword.fetch(opts, :values) do
      :error -> {:ok, nil}
      {:ok, true} -> {:ok, :all}
      {:ok, false} -> {:ok, []}
      {:ok, name} when is_binary(name) and name != "" -> {:ok, [name]}
      {:ok, names} when is_list(names) -> normalize_names(names)
      {:ok, _other} -> {:error, "ERR flow values must be true, false, a name, or a name list"}
    end
  end

  defp normalize_names(names) do
    if Enum.all?(names, &(is_binary(&1) and &1 != "")),
      do: {:ok, Enum.uniq(names)},
      else: {:error, "ERR flow value name must be a non-empty string"}
  end
end
