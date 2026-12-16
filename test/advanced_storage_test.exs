defmodule AdvancedStorageTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Sandbox, GridFile, Versioning, Storage}
  require Ash.Query

  setup do
    :ok = Sandbox.checkout()
    %{opts: Sandbox.options(TestRepo)}
  end

  test "GridFS reference and bounded file streaming" do
    bytes = :binary.copy("ab", 400_000)
    file = GridFile.upload!(Asset, "example", ["prefix", bytes], metadata: %{"format" => "test"})
    assert file.size == 800_006
    row = Ash.create!(Asset, %{file: file})
    assert Ash.get!(Asset, row.id).file == file
    chunks = Enum.to_list(GridFile.stream!(Asset, file))
    assert length(chunks) > 2
    assert IO.iodata_to_binary(chunks) == "prefix" <> bytes
    assert {:ok, %{"id" => id}} = GridFile.dump_to_embedded(file, [])
    assert is_binary(id)
    assert {:ok, _} = GridFile.delete(Asset, file)
    assert_raise ArgumentError, fn -> GridFile.stream!(Asset, file) end
    empty = GridFile.upload!(Asset, "empty", [])
    assert [] = GridFile.stream!(Asset, empty)

    assert_raise RuntimeError, fn ->
      GridFile.upload!(Asset, "broken", Stream.map([1], fn _ -> raise "failed" end))
    end

    assert :error = GridFile.cast_input(%{}, [])
  end

  test "lazy and bulk format upgrades skip current writes", %{opts: opts} do
    assert {:ok, _} = Storage.provision(Asset)
    fresh = Ash.create!(Asset, %{title: "new"})
    assert [fresh.id] == Enum.map(Ash.read!(Ash.Query.filter(Asset, title == "NEW")), & &1.id)
    a = Ash.UUID.generate()
    b = Ash.UUID.generate()

    {:ok, _} =
      Mongo.insert_many(
        TestRepo,
        "assets",
        [
          %{"_id" => a, "legacy" => "first"},
          %{"_id" => b, "title" => "second", "__ash_version" => 1}
        ],
        opts
      )

    assert Versioning.get!(Asset, a).title == "FIRST"
    assert Ash.get!(Asset, b).title == "second"
    assert {:ok, 1} = Versioning.upgrade(Asset)
    assert {:ok, 0} = Versioning.upgrade(Asset)
    assert Ash.get!(Asset, b).title == "SECOND"
    assert Ash.get!(Asset, fresh.id).title == "new"
    assert_raise ArgumentError, fn -> Versioning.upgrade(AuditItem) end
  end

  test "sharding checks ordered unique prefixes and refuses replica sets" do
    alias AshMongoDB.Sharding
    assert %{"zone" => nil} = BSON.decode(BSON.encode(%{zone: %Sharding.Unassigned{}}))
    assert [{"_id", 1}] = Sharding.key(FastItem)

    assert :ok =
             Sharding.validate!(FastItem, [[name: "ok", unique: true, key: [_id: 1, value: 1]]])

    assert_raise ArgumentError, fn ->
      Sharding.validate!(FastItem, [[name: "bad", unique: true, key: [value: 1]]])
    end

    assert_raise ArgumentError, fn -> Sharding.zone_range(FastItem, [], [], "invalid") end
    assert_raise ArgumentError, fn -> Sharding.status(Author) end
    assert {:error, :requires_mongos} = Sharding.status(FastItem)
    assert {:error, :requires_mongos} = Sharding.apply_key(FastItem)
  end
end
