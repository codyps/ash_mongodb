defmodule DriverOptionsTest do
  use ExUnit.Case, async: false
  alias AshMongoDB.{Native, Connection}

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    old = Application.fetch_env(:ash_mongodb, :write_concern)

    on_exit(fn ->
      case old do
        :error -> Application.delete_env(:ash_mongodb, :write_concern)
        {:ok, value} -> Application.put_env(:ash_mongodb, :write_concern, value)
      end
    end)
  end

  test "hints and bounded batches reach normal Ash reads" do
    for i <- 1..3, do: Ash.create!(Author, %{name: to_string(i)})

    q =
      Native.read_options(Author,
        hint: "_id_",
        batch_size: 1,
        allow_disk_use: true,
        read_preference: :primary
      )

    assert length(Ash.read!(q)) == 3
    assert Ash.count!(q) == 3
    assert {:error, _} = Ash.read(Native.read_options(Author, hint: "missing"))
    assert_raise ArgumentError, fn -> Native.read_options(Author, database: "bad") end
    assert_raise ArgumentError, fn -> Native.read_options(Author, batch_size: 0) end
    assert_raise ArgumentError, fn -> Native.read_options(Author, read_preference: :invalid) end
  end

  test "acknowledged write concern on individual and transactional writes" do
    Application.put_env(:ash_mongodb, :write_concern, w: :majority, j: true, wtimeout: 5000)
    row = Ash.create!(Author, %{name: "one"})
    assert {:ok, :ok} = Ash.transaction(Author, fn -> Ash.destroy!(row) end)
    assert Ash.count!(Author) == 0
    Application.put_env(:ash_mongodb, :write_concern, w: 0)
    assert_raise ArgumentError, fn -> Connection.write_concern() end
  end
end
