defmodule DocumentMigrationTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.DocumentMigration, as: DM
  @moduletag :tmp_dir
  defp baseline(path) do
    {:created, file} = DM.generate(TenantItem, path: path)
    {plan, _} = Code.eval_file(file)

    old =
      plan.fields
      |> Map.delete(:value)
      |> Map.delete(:name)
      |> Map.put(:legacy, %{plan.fields.name | source: "old", type: Ash.Type.Integer})
      |> Map.put(:extra, %{plan.fields.name | source: "extra"})

    File.write!(file, inspect(%{plan | fields: old}))
  end

  test "CLI saves a baseline", %{tmp_dir: path} do
    Mix.Tasks.AshMongodb.GenerateDocuments.run(["TenantItem", "--path", path])
    assert :unchanged = DM.generate(TenantItem, path: path)
  end

  test "generate rename, conversion and default without guessing removals", %{tmp_dir: path} do
    baseline(path)
    opts = [path: path, rename: [legacy: :name]]

    assert {:preview,
            %{
              steps: [
                {:rename, "old", "name"},
                {:convert, "name", "string"},
                {:default, "value", 0},
                {:retain, "extra"}
              ]
            }} = DM.generate(TenantItem, [dry_run: true] ++ opts)

    assert {:created, _} = DM.generate(TenantItem, opts)
    assert :unchanged = DM.generate(TenantItem, path: path)
  end

  test "resume across restarts and guard completed history per tenant", %{tmp_dir: path} do
    :ok = AshMongoDB.Sandbox.checkout()
    baseline(path)
    {:created, file} = DM.generate(TenantItem, path: path, rename: [legacy: :name])

    for tenant <- ["one", "two"] do
      db = AshMongoDB.Connection.options(TenantItem, %{tenant: tenant})
      Mongo.insert_many!(TestRepo, "items", Enum.map(1..5, &%{"old" => &1, "extra" => 1}), db)
    end

    run = fn opts ->
      AshMongoDB.Backfill.run(TenantItem, opts ++ [path: path, tenant: "one", batch_size: 2])
    end

    assert {:preview, [_, _]} = run.(dry_run: true)
    assert %{status: :paused, modified: 2} = run.(max_batches: 1)
    original = File.read!(file)
    File.write!(file, String.replace(original, "extra", "changed"))
    assert_raise ArgumentError, ~r/history/, fn -> run.([]) end
    File.write!(file, original)
    db = AshMongoDB.Connection.options(TenantItem, %{tenant: "one"})

    Mongo.update_one!(
      TestRepo,
      "items",
      %{"name" => %{"$exists" => true}},
      %{"$set" => %{"value" => 8}},
      db
    )

    assert %{status: :complete, modified: 12} = run.([])
    assert %{modified: 0} = run.([])

    assert 5 ==
             Mongo.count_documents!(
               TestRepo,
               "items",
               %{"name" => %{"$type" => "string"}, "extra" => 1},
               db
             )

    assert 1 == Mongo.count_documents!(TestRepo, "items", %{"value" => 8}, db)

    assert 5 ==
             Mongo.count_documents!(
               TestRepo,
               "items",
               %{"old" => %{"$exists" => true}},
               AshMongoDB.Connection.options(TenantItem, %{tenant: "two"})
             )

    File.write!(file, String.replace(File.read!(file), "extra", "changed"))
    assert_raise ArgumentError, ~r/history/, fn -> run.([]) end
  end

  test "never overwrite a rename target", %{tmp_dir: path} do
    :ok = AshMongoDB.Sandbox.checkout()
    baseline(path)
    DM.generate(TenantItem, path: path, rename: [legacy: :name])
    db = AshMongoDB.Connection.options(TenantItem, %{tenant: "x"})
    Mongo.insert_one!(TestRepo, "items", %{"old" => 1, "name" => "keep"}, db)

    assert_raise ArgumentError, ~r/target already exists/, fn ->
      AshMongoDB.Backfill.run(TenantItem, path: path, tenant: "x")
    end

    assert %{"old" => 1, "name" => "keep"} = Mongo.find_one(TestRepo, "items", %{}, db)
  end

  test "no writes when a manual change is pending", %{tmp_dir: path} do
    :ok = AshMongoDB.Sandbox.checkout()
    {:created, file} = DM.generate(TenantItem, path: path)
    {snapshot, _} = Code.eval_file(file)
    File.write!(file, inspect(%{snapshot | fields: Map.drop(snapshot.fields, [:name])}))

    assert {:preview, %{steps: [{:manual, "name", :required}]}} =
             DM.generate(TenantItem, path: path, dry_run: true)

    DM.generate(TenantItem, path: path)

    assert_raise ArgumentError, ~r/manual migration/, fn ->
      AshMongoDB.Backfill.run(TenantItem, path: path, tenant: "test")
    end

    assert {:preview, [_, _]} =
             AshMongoDB.Backfill.run(TenantItem, path: path, tenant: "test", dry_run: true)
  end
end
