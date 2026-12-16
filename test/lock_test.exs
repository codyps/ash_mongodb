defmodule LockTest do
  use ExUnit.Case, async: true
  require Ash.Query
  alias AshMongoDB.Sandbox

  setup do
    :ok = Sandbox.checkout()
    for n <- 1..3, do: Ash.create!(Author, %{name: to_string(n), score: n})
    :ok
  end

  defp locked(n), do: Author |> Ash.Query.filter(score == ^n) |> Ash.Query.lock(:for_update)

  test "lock requires a transaction and refuses unsupported lock types" do
    assert {:error, e} = Ash.read(locked(1))
    assert Exception.message(e) =~ "active Ash transaction"
    refute Ash.Query.lock(Author, :skip_locked).valid?
  end

  test "a second transaction conflicts only on rows selected by the first" do
    assert {:ok, :done} =
             Ash.transaction(Author, fn ->
               q =
                 Author
                 |> Ash.Query.sort(:score)
                 |> Ash.Query.limit(1)
                 |> Ash.Query.lock(:for_update)

               assert [%{score: 1}] = Ash.read!(q)

               assert {:ok, [%{score: 2}]} =
                        Task.async(fn ->
                          Ash.transaction(Author, fn -> Ash.read!(locked(2)) end)
                        end)
                        |> Task.await()

               assert {:error, conflict} =
                        Task.async(fn ->
                          Ash.transaction(Author, fn -> Ash.read!(locked(1)) end)
                        end)
                        |> Task.await()

               assert Exception.message(conflict) =~ ~r/write ?conflict/i
               :done
             end)

    assert {:ok, [%{score: 1}]} = Ash.transaction(Author, fn -> Ash.read!(locked(1)) end)

    for doc <- Mongo.find(TestRepo, "authors", %{}, Sandbox.options(TestRepo)) do
      refute Enum.any?(Map.keys(doc), &String.starts_with?(&1, "__ash_lock_"))
    end
  end

  test "context tenants lock independently and an empty read locks nothing" do
    for tenant <- ["one", "two"], do: Ash.create!(TenantItem, %{name: "item"}, tenant: tenant)
    query = Ash.Query.lock(TenantItem, :for_update)

    assert {:ok, :done} =
             Ash.transaction(TenantItem, fn ->
               assert [%{name: "item"}] = Ash.read!(query, tenant: "one")
               assert [] = Ash.read!(Ash.Query.filter(query, name == "missing"), tenant: "one")

               assert {:ok, [_]} =
                        Task.async(fn ->
                          Ash.transaction(TenantItem, fn -> Ash.read!(query, tenant: "two") end)
                        end)
                        |> Task.await()

               :done
             end)
  end

  test "standalone aggregates cannot silently ignore a lock" do
    assert {:error, error} = Ash.count(locked(1))
    assert Exception.message(error) =~ "aggregate"
  end

  test "page lookahead stays available to concurrent writers" do
    for {action, opts} <- [paged: [offset: 0, limit: 1, count: true], cursor: [limit: 1]],
        prepared? <- [false, true] do
      assert {:ok, :done} =
               Ash.transaction(Author, fn ->
                 base = if prepared?, do: Ash.Query.for_read(Author, action), else: Author
                 query = base |> Ash.Query.sort(:score) |> Ash.Query.lock(:for_update)

                 assert %{results: [%{score: 1}], more?: true} =
                          Ash.read!(query, action: action, page: opts)

                 assert {:ok, %{score: 2}} =
                          Task.async(fn ->
                            Ash.transaction(Author, fn ->
                              [row] = Ash.read!(locked(2))
                              Ash.update!(row, %{name: "other"})
                            end)
                          end)
                          |> Task.await()

                 :done
               end)
    end
  end

  test "rollback releases locks and undoes subsequent updates" do
    assert :done =
             Sandbox.rollback(Author, fn ->
               [a] = Ash.read!(locked(1))
               Ash.update!(a, %{score: 10})
               :done
             end)

    assert {:ok, [%{score: 1}]} = Ash.transaction(Author, fn -> Ash.read!(locked(1)) end)
  end

  test "the SQL spelling of FOR UPDATE uses the same transaction guard" do
    query = Author |> Ash.Query.lock("for update") |> Ash.Query.limit(1)
    assert {:error, _} = Ash.read(query)
    assert {:ok, [_]} = Ash.transaction(Author, fn -> Ash.read!(query) end)
    refute Ash.Query.lock(Author, "FOR UPDATE SKIP LOCKED").valid?
  end
end
