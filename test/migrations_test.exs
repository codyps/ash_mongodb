defmodule MigrationsTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Migrations, Schema, Sandbox, Connection}
  @moduletag :tmp_dir

  setup %{tmp_dir: dir} do
    :ok = Sandbox.checkout()
    %{opts: [path: dir]}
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
    AshMongoDB.DataLayer.setup(args)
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
    assert_raise ArgumentError, ~r/changed since/, fn -> Migrations.run(Author, :down, opts) end
  end
end
