defmodule ToolsTest do
  use ExUnit.Case, async: false
  require Ash.Query
  alias AshMongoDB.{Sandbox, Schema}
  alias Mix.Tasks.AshMongodb.Gen.Resource, as: Generator
  @moduletag :tmp_dir
  setup do
    :ok = Sandbox.checkout()
  end

  test "integration with Igniter installs the supervised driver" do
    project = Igniter.Test.test_project()
    installed = Mix.Tasks.AshMongodb.Install.install(project, Example.Mongo)
    diff = Igniter.Test.diff(installed)
    assert diff =~ "MONGODB_URL"
    assert diff =~ "Example.Mongo"
  end

  test "infer a private read resource without overwriting a file", %{tmp_dir: dir} do
    doc = %{
      "_id" => Mongo.object_id(),
      "date" => DateTime.utc_now(),
      "name" => "A",
      "value" => 2,
      "flag" => true,
      "meta" => %{},
      "values" => [1.5],
      "price" => Decimal.new("12")
    }

    {:ok, _} = Mongo.insert_one(TestRepo, "infer", doc, Sandbox.options(TestRepo))
    file = Path.join(dir, "item.ex")

    args = [
      "Example.Item",
      "--domain",
      "TestDomain",
      "--repo",
      "TestRepo",
      "--collection",
      "infer",
      "--output",
      file
    ]

    Generator.run(args)
    src = File.read!(file)
    assert src =~ "AshMongoDB.ObjectId"
    assert src =~ "{:array, :float}"
    assert src =~ ":decimal"
    assert_raise File.Error, fn -> Generator.run(args) end

    for docs <- [
          [],
          [Map.put(doc, "id", "duplicate")],
          [Map.put(doc, "invalid-field", true)],
          [doc, Map.put(doc, "value", true)],
          [Map.put(doc, "values", [])],
          [Map.put(doc, "values", [2, true])]
        ] do
      assert_raise Mix.Error, fn ->
        Generator.generate("Example.Item", "TestRepo", "TestDomain", "infer", docs)
      end
    end
  end

  test "explain uses hinted indexes and reports scans" do
    :ok = Schema.ensure_indexes(Author)
    Ash.create!(Author, %{name: "one"})

    q =
      Author
      |> Ash.Query.filter(name == "one")
      |> AshMongoDB.Native.read_options(hint: "unique_name")

    assert {:ok, %{collection_scan?: false, indexes: ["unique_name"], returned: 1}} =
             AshMongoDB.diagnostics(q)

    assert {:ok, %{collection_scan?: true}} =
             AshMongoDB.diagnostics(Ash.Query.filter(Author, score > 1))
  end

  test "tracing preserves successful and failed operations" do
    Application.put_env(:ash_mongodb, :opentelemetry, true)
    on_exit(fn -> Application.delete_env(:ash_mongodb, :opentelemetry) end)
    Ash.create!(FastItem, %{id: 1})
    assert {:error, _} = Ash.create(FastItem, %{id: 1})
    assert Ash.count!(FastItem) == 1
  end

  test "registered query functions expose usable signatures and readable expressions" do
    for fun <- AshMongoDB.Embedded.functions() ++ AshMongoDB.Search.functions() do
      assert length(fun.args()) == length(fun.returns())

      refute inspect(struct(fun, arguments: List.duplicate(1, length(hd(fun.args()))))) =~
               "Inspect.Error"
    end

    result = %AshMongoDB.WriteResult{previous_values: %{secret: "private"}}
    refute inspect(result) =~ "private"
  end

  test "squash task creates only a fresh baseline", %{tmp_dir: dir} do
    AshMongoDB.Migrations.generate(Post, path: dir)
    out = Path.join(dir, "output")
    Mix.Tasks.AshMongodb.Squash.run(["--resource", "Post", "--path", dir, "--output", out])
    assert File.exists?(Path.join([out, "Post", "000001_baseline.exs"]))
  end
end
