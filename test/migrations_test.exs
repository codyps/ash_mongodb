defmodule MigrationsTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Migrations, Schema, Sandbox, Connection}
  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    :ok = Sandbox.checkout()
    %{opts: [path: dir]}
  end

  test "preview is lock-free and rollback only drops owned indexes", %{opts: opts} do
    {:created, _} = Migrations.generate(Author, opts)
    preview = [dry_run: true] ++ opts

    assert %{
             steps: [
               %{create: ["unique_name"], unique_builds: ["unique_name"], destructive?: false}
             ]
           } = Migrations.run(Author, :up, preview)

    assert [] == Enum.to_list(Mongo.show_collections(TestRepo, Sandbox.options(TestRepo)))
    Ash.create!(Author, %{name: "one"})
    assert %{stats: %{"count" => 1, "size" => bytes}} = Migrations.run(Author, :up, preview)
    assert bytes > 0
    :ok = Schema.ensure_indexes(Author)

    assert %{steps: [%{create: [], verify_existing: ["unique_name"]}]} =
             Migrations.run(Author, :up, preview)

    assert {:applied, 1} = Migrations.run(Author, :up, opts)
    assert %{steps: [%{drop: []}]} = Migrations.run(Author, :down, preview)
    assert %{applied: 1} = Migrations.run(Author, :status, opts)
  end

  test "generate, check, apply and reverse a custom compound index", %{opts: opts} do
    assert {:pending, path} = Migrations.generate(Post, [check: true] ++ opts)
    assert {:preview, code} = Migrations.generate(Post, [dry_run: true] ++ opts)
    refute File.exists?(path)
    assert {:created, ^path} = Migrations.generate(Post, opts)
    assert File.read!(path) == code
    assert :unchanged = Migrations.generate(Post, opts)
    assert %{applied: 0, pending: 1} = Migrations.run(Post, :status, opts)
    assert {:applied, 1} = Migrations.run(Post, :up, opts)
    assert {:applied, 0} = Migrations.run(Post, :up, opts)
    assert "by_author" in Mongo.list_index_names(TestRepo, "posts", Sandbox.options(TestRepo))
    assert {:rolled_back, 1} = Migrations.run(Post, :down, opts)
    refute "by_author" in Mongo.list_index_names(TestRepo, "posts", Sandbox.options(TestRepo))
    assert :unchanged = Migrations.run(Post, :down, opts)
  end

  test "preserve preexisting indexes and detect edited history", %{opts: opts} do
    :ok = Schema.ensure_indexes(Author)
    {:created, path} = Migrations.generate(Author, opts)
    {:applied, 1} = Migrations.run(Author, :up, opts)
    code = File.read!(path)
    File.write!(path, String.replace(code, "unique_name", "changed"))

    assert_raise ArgumentError, ~r/changed migration/, fn ->
      Migrations.run(Author, :down, opts)
    end

    File.write!(path, code)
    {:rolled_back, 1} = Migrations.run(Author, :down, opts)
    assert "unique_name" in Mongo.list_index_names(TestRepo, "authors", Sandbox.options(TestRepo))
  end

  test "tenant migrations and data version history are independent", %{opts: opts} do
    {:created, _} = Migrations.generate(TenantItem, opts)

    for tenant <- ["a", "b"] do
      db = Connection.options(TenantItem, %{tenant: tenant})
      args = [tenant: tenant] ++ opts
      assert {:applied, 1} = Migrations.run(TenantItem, :up, args)

      assert {:ok, :applied} =
               Schema.migrate_resource(TenantItem, 1, fn TestRepo, ^db -> :ok end, args)

      assert {:ok, :already_applied} =
               Schema.migrate_resource(TenantItem, 1, fn _, _ -> flunk() end, args)
    end
  end

  test "Mix and Ash callbacks check drift and honor resource selection", %{tmp_dir: dir} do
    args = ["--resource", "Author", "--path", dir]

    assert_raise Mix.Error, ~r/Missing migration/, fn ->
      AshMongoDB.DataLayer.codegen(args ++ ["--check", "--name", nil])
    end

    AshMongoDB.DataLayer.codegen(args ++ ["--name", "initial"])
    AshMongoDB.DataLayer.codegen(args ++ ["--check"])
    AshMongoDB.DataLayer.migrate(args ++ ["--dry-run"])
    assert %{applied: 0} = Migrations.run(Author, :status, path: dir)
    AshMongoDB.DataLayer.setup(args)
    AshMongoDB.DataLayer.rollback(args ++ ["--dry-run"])
    assert %{applied: 1} = Migrations.run(Author, :status, path: dir)
    Mix.Tasks.AshMongodb.Status.run(args)
    AshMongoDB.DataLayer.rollback(args)

    assert_raise Mix.Error, ~r/tenant/, fn ->
      AshMongoDB.DataLayer.migrate(["--resource", "TenantItem"])
    end
  end

  test "rollback refuses changed indexes", %{opts: opts} do
    {:created, _} = Migrations.generate(Author, opts)
    {:applied, 1} = Migrations.run(Author, :up, opts)
    db = Sandbox.options(TestRepo)
    :ok = Mongo.drop_index(TestRepo, "authors", "unique_name", db)
    :ok = Mongo.create_indexes(TestRepo, "authors", [[name: "unique_name", key: [score: 1]]], db)

    assert %{steps: [%{conflicts: ["index unique_name changed since migration"]}]} =
             Migrations.run(Author, :down, [dry_run: true] ++ opts)

    assert_raise ArgumentError, ~r/changed since/, fn -> Migrations.run(Author, :down, opts) end
  end

  defp previous_post_snapshot(opts, indexes) do
    dir = Path.join(opts[:path], "Post")
    File.mkdir_p!(dir)

    File.write!(
      Path.join(dir, "000001_old.exs"),
      inspect(%{version: 1, collection: "posts", indexes: indexes})
    )
  end

  defp post_indexes do
    Mongo.list_indexes(TestRepo, "posts", Sandbox.options(TestRepo))
    |> Map.new(&{&1["name"], &1["key"]})
  end

  test "replacement and removal require opt-in, roll back and reapply", %{opts: opts} do
    previous_post_snapshot(opts, [
      [name: "by_author", key: [author_id: 1]],
      [name: "old", key: [likes: 1]]
    ])

    assert_raise ArgumentError, ~r/allow-drop/, fn -> Migrations.generate(Post, opts) end
    flags = [allow_drop: true] ++ opts
    assert {:created, _} = Migrations.generate(Post, flags)

    assert %{
             steps: [
               %{create: ["by_author", "old"]},
               %{
                 replace: ["by_author"],
                 drop: ["by_author", "old"],
                 destructive?: true,
                 requires_allow_drop?: true,
                 conflicts: []
               }
             ]
           } = Migrations.run(Post, :up, [dry_run: true] ++ opts)

    assert_raise ArgumentError, ~r/allow-drop/, fn -> Migrations.run(Post, :up, opts) end
    assert %{applied: 0} = Migrations.run(Post, :status, opts)
    assert {:applied, 2} = Migrations.run(Post, :up, flags)
    assert post_indexes()["by_author"] == %{"author_id" => 1, "likes" => -1}
    refute post_indexes()["old"]
    assert {:rolled_back, 2} = Migrations.run(Post, :down, opts)
    assert post_indexes()["by_author"] == %{"author_id" => 1}
    assert post_indexes()["old"] == %{"likes" => 1}
    assert {:applied, 1} = Migrations.run(Post, :up, flags)
    assert {:rolled_back, 2} = Migrations.run(Post, :down, opts)
    assert {:rolled_back, 1} = Migrations.run(Post, :down, opts)
    assert Map.keys(post_indexes()) == ["_id_"]
  end

  test "cannot remove an index owned outside migration history", %{opts: opts} do
    index = [name: "old", key: [likes: 1]]
    previous_post_snapshot(opts, [index])
    :ok = Mongo.create_indexes(TestRepo, "posts", [index], Sandbox.options(TestRepo))
    flags = [allow_drop: true] ++ opts
    {:created, _} = Migrations.generate(Post, flags)
    assert_raise ArgumentError, ~r/unmanaged/, fn -> Migrations.run(Post, :up, flags) end
    assert post_indexes()["old"]
  end

  test "failed unique replacement restores the original index", %{opts: opts} do
    previous_post_snapshot(opts, [[name: "likes", key: [likes: 1]]])

    File.write!(
      Path.join(opts[:path], "Post/000002_new.exs"),
      inspect(%{
        version: 2,
        collection: "posts",
        indexes: [[name: "likes", key: [likes: 1], unique: true]]
      })
    )

    for _ <- 1..2, do: Ash.create!(Post, %{likes: 1})
    assert_raise Mongo.Error, fn -> Migrations.run(Post, :up, [allow_drop: true] ++ opts) end
    assert post_indexes()["likes"] == %{"likes" => 1}
    assert %{applied: 1, pending: 1} = Migrations.run(Post, :status, opts)
    Ash.create!(Post, %{likes: 1})
  end

  test "validators enforce BSON types and required fields and roll back", %{opts: opts} do
    {:created, _} = Migrations.generate(FastItem, opts)
    assert :unchanged = Migrations.generate(FastItem, opts)
    assert {:applied, 1} = Migrations.run(FastItem, :up, opts)
    assert %{id: 1} = Ash.create!(FastItem, %{id: 1})

    invalid = fn ->
      Mongo.insert_one(
        TestRepo,
        "fast",
        %{"_id" => 2, "value" => "invalid"},
        Sandbox.options(TestRepo)
      )
    end

    assert {:error, _} = invalid.()
    assert {:rolled_back, 1} = Migrations.run(FastItem, :down, opts)
    assert {:ok, _} = invalid.()
    assert {:applied, 1} = Migrations.run(FastItem, :up, opts)
    Mongo.command!(TestRepo, [collMod: "fast", validator: %{other: 3}], Sandbox.options(TestRepo))

    assert_raise ArgumentError, ~r/changed collection validator/, fn ->
      Migrations.run(FastItem, :down, opts)
    end
  end
end
