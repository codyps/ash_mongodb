defmodule ConsistencyTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Consistency, Connection, Native}

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "scoped concern with acknowledgement and transaction timeout" do
    assert :ok =
             Consistency.with_options(
               Author,
               [write_concern: [w: :majority], max_commit_time_ms: 3000],
               fn ->
                 assert Connection.write_concern() == [w: :majority]
                 Ash.create!(Author, %{name: "A"})
                 assert_raise ArgumentError, fn -> Connection.options(ArchivedAuthor, %{}) end
                 :ok
               end
             )

    assert [] = Consistency.options()

    assert_raise ArgumentError, fn ->
      Consistency.with_options(Author, [write_concern: [w: 0]], fn -> :ok end)
    end

    assert [_] = Ash.read!(Native.read_options(Author, read_concern: :majority))
    assert_raise ArgumentError, fn -> Native.read_options(Author, read_concern: :bad) end
  end

  test "causal session follows synchronous Ash writes, reads and awaited tasks" do
    assert :done =
             Consistency.causal(Author, fn ->
               session = Mongo.get_session([])
               row = Ash.create!(Author, %{name: "a"})
               assert Ash.get!(Author, row.id).name == "a"

               assert {^session, 1} =
                        Consistency.await(fn -> {Mongo.get_session([]), Ash.count!(Author)} end)

               Ash.update!(row, %{score: 4})
               assert Ash.get!(Author, row.id).score == 4
               :done
             end)

    assert is_nil(Mongo.get_session([]))
    assert_raise ArgumentError, fn -> Consistency.await(fn -> nil end) end
  end

  test "snapshot hides later writes and rolls back errors" do
    a = Ash.create!(Author, %{name: "a"})

    assert {:ok, 1} =
             Consistency.snapshot(
               Author,
               fn ->
                 Task.async(fn -> Ash.create!(Author, %{name: "b"}) end) |> Task.await()
                 {:ok, Ash.count!(Author)}
               end,
               retry_seconds: 1,
               timeout: 5000
             )

    assert Ash.count!(Author) == 2

    assert {:error, :stop} =
             Consistency.snapshot(Author, fn ->
               Ash.destroy!(a)
               {:error, :stop}
             end)

    assert Ash.count!(Author) == 2
  end

  test "expired callback does not commit and invalid options do not leak" do
    assert {:error, %RuntimeError{}} =
             Consistency.snapshot(
               Author,
               fn ->
                 Ash.create!(Author, %{name: "expire"})
                 send(self(), :wrote_before_expiry)
                 Process.sleep(max(0, Connection.remaining(3000)) + 20)
                 :ok
               end,
               timeout: 3000
             )

    assert_received :wrote_before_expiry

    assert Ash.count!(Author) == 0

    assert_raise ArgumentError, fn ->
      Consistency.snapshot(Author, fn -> :ok end, retry_seconds: -1)
    end
  end

  test "recovery only releases the local dead owner's lock" do
    alias AshMongoDB.{Migrations, Sandbox}
    parent = self()

    pid =
      spawn(fn ->
        receive do
          :go ->
            Migrations.with_lock(Author, [recover_after_ms: 100], fn ->
              send(parent, :locked)
              Process.sleep(:infinity)
            end)
        end
      end)

    :ok = Sandbox.allow(self(), pid)
    send(pid, :go)
    assert_receive :locked, 2000
    Process.sleep(150)
    assert_raise ArgumentError, fn -> Migrations.with_lock(Author, [], fn -> :ok end) end
    Process.exit(pid, :kill)
    wait_release(100)
    assert :ok = Migrations.with_lock(Author, [recover_after_ms: 100], fn -> :ok end)
  end

  defp wait_release(0), do: flunk("lock not released")

  defp wait_release(n) do
    if Mongo.find_one(TestRepo, "__ash_schema_locks", %{}, AshMongoDB.Sandbox.options(TestRepo)) do
      Process.sleep(20)
      wait_release(n - 1)
    end
  end
end
