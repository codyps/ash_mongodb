defmodule AshMongoDB.DocumentationTest do
  use ExUnit.Case, async: true

  test "public API functions have docs, parsable examples and typespecs" do
    for module <- Application.spec(:ash_mongodb, :modules),
        String.starts_with?(Atom.to_string(module), "Elixir.AshMongoDB"),
        {:docs_v1, _, _, _, module_doc, _, entries} = Code.fetch_docs(module),
        module_doc != :hidden do
      assert is_map(module_doc), "Missing module docs for #{inspect(module)}"
      {:ok, specs} = Code.Typespec.fetch_specs(module)

      for {{:type, name, arity}, _, _, doc, _} <- entries, doc != :hidden do
        assert is_map(doc), "Missing typedoc for #{inspect(module)}.#{name}/#{arity}"
      end

      functions = Map.new(specs)

      for {{:function, name, arity}, _, _, doc, _} <- entries,
          doc != :hidden,
          # Injected by Ash.Type and GenServer.
          {name, arity} not in [{:handle_change?, 0}, {:prepare_change?, 0}, {:child_spec, 1}] do
        label = "#{inspect(module)}.#{name}/#{arity}"
        assert Map.has_key?(functions, {name, arity}), "Missing spec for #{label}"
        assert %{"en" => text} = doc, "Missing docs for #{label}"
        example = text |> String.split("\n") |> Enum.filter(&String.starts_with?(&1, "    "))
        assert example != [], "Missing example for #{label}"
        Code.string_to_quoted!(Enum.join(example, "\n"), file: label)
      end
    end
  end

  test "the reference covers all adapter expression functions" do
    reference = File.read!(Path.expand("../guides/expressions.md", __DIR__))

    for fun <- AshMongoDB.DataLayer.functions(nil), fun != Ash.Query.Function.RequiredError do
      assert reference =~ "`#{fun.name()}("
    end
  end

  test "Elixir examples in the guides parse" do
    for path <- Path.wildcard(Path.expand("../guides/*.md", __DIR__)),
        [_, code] <- Regex.scan(~r/```elixir\n(.*?)```/s, File.read!(path)) do
      Code.string_to_quoted!(code, file: path)
    end
  end
end
