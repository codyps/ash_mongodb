defmodule StorageTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Storage, Sandbox}

  setup do
    :ok = Sandbox.checkout()
  end

  test "workers claim exclusively and stale handles cannot release another lease" do
    row = Ash.create!(Inventory, %{})
    claims = for _ <- 1..4, do: Task.async(fn -> Storage.claim(Inventory, 5000) end)
    assert [{:ok, lease}] = Task.await_many(claims) -- [:empty, :empty, :empty]
    assert lease.record.id == row.id
    assert :ok = Storage.renew(Inventory, lease.token, 2000)
    assert :ok = Storage.release(Inventory, lease.token)
    assert {:ok, _} = Storage.claim(Inventory, 1000)
    assert :lost = Storage.release(Inventory, lease.token)
    assert_raise ArgumentError, fn -> Storage.claim(ScopedItem, 5000) end
  end

  test "capped and time series collection configuration" do
    assert {:ok, _} = Storage.create(Inventory, capped: true, size: 1_048_576)

    assert {:ok, _} =
             Storage.create(Measurement,
               timeseries: %{timeField: "recorded"},
               expireAfterSeconds: 86400
             )
  end

  test "gridfs round trip" do
    alias Mongo.GridFs.{Upload, Download, Bucket}
    bucket = Storage.bucket(Inventory)
    upload = Upload.open_upload_stream(bucket, "sample")
    bytes = :binary.copy("a", 300_000)
    Enum.into([bytes], upload)
    assert %Bucket{} = Storage.bucket(Inventory)
    assert {:ok, stream} = Download.open_download_stream(bucket, upload.id)
    assert bytes == IO.iodata_to_binary(Enum.to_list(stream))
    Bucket.delete(bucket, upload.id)
  end
end

defmodule SchemaOpsTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Sandbox, Migrations}
  @moduletag :tmp_dir
  setup %{tmp_dir: dir} do
    :ok = Sandbox.checkout()
    %{opts: [path: dir]}
  end

  test "validate nested fields, enum values and string bounds and detect live TTL drift", %{
    opts: opts
  } do
    {:created, _} = Migrations.generate(Inventory, opts)
    assert {:applied, 1} = Migrations.run(Inventory, :up, opts)
    assert %{drift: []} = Migrations.run(Inventory, :status, opts)

    for attrs <- [
          %{"state" => "bad"},
          %{"nested" => %{"count" => -1}},
          %{"label" => String.duplicate("A", 13)}
        ] do
      assert {:error, %Mongo.WriteError{write_errors: [%{"code" => 121}]}} =
               Mongo.insert_one(
                 TestRepo,
                 "inventory",
                 Map.merge(%{"_id" => Ash.UUID.generate(), "revision" => 1}, attrs),
                 Sandbox.options(TestRepo)
               )
    end

    Ash.create!(Inventory, %{state: :active, nested: %{count: 2}})
    :ok = Mongo.drop_index(TestRepo, "inventory", "ttl_expires", Sandbox.options(TestRepo))
    assert %{drift: ["ttl_expires"]} = Migrations.run(Inventory, :status, opts)

    assert {:created, file} =
             Migrations.squash(Inventory, [output: Path.join(opts[:path], "fresh")] ++ opts)

    assert {%{version: 1}, _} = Code.eval_file(file)
  end

  test "competing schema changes fail without leaving a lock", %{opts: opts} do
    Migrations.generate(Post, opts)

    Migrations.with_lock(Post, opts, fn ->
      task =
        Task.async(fn ->
          assert_raise ArgumentError, ~r/already running/, fn ->
            Migrations.run(Post, :up, opts)
          end
        end)

      Task.await(task)
    end)

    assert {:applied, 1} = Migrations.run(Post, :up, opts)
  end
end
