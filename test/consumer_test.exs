defmodule ConsumerTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Consumer, Native, Storage, Sandbox}
  @moduletag timeout: 15000
  setup do
    :ok = Sandbox.checkout()
  end

  def notify(event), do: {:sent, event.metadata.operation}

  test "pre-images, exact post-images and physical changed fields" do
    {:ok, _} = Storage.create(Author, changeStreamPreAndPostImages: %{enabled: true})
    a = Ash.create!(Author, %{name: "abc", score: 1})
    stream = Native.watch!(Author, images: :required, operations: [:update, :delete])
    opts = Sandbox.options(TestRepo)

    {:ok, _} =
      Mongo.update_one(TestRepo, "authors", %{"_id" => a.id}, %{"$set" => %{"score" => 3}}, opts)

    Ash.destroy!(a)
    [first, last] = Enum.take(stream, 2)
    assert first.data.score == 3
    assert first.metadata.before.score == 1
    assert first.metadata.changed_paths == ["score"]
    assert last.metadata.before.score == 3
    assert last.metadata.operation == "delete"
    assert {:sent, "update"} = Consumer.dispatch(first, {:notifier, __MODULE__})
    assert_raise ArgumentError, fn -> Native.watch!(Author, operations: [:bad]) end

    assert_raise ArgumentError, fn ->
      Native.watch!(Author, start_after: %{}, resume_after: %{})
    end
  end

  test "database cursor observes other collections" do
    stream = Native.watch_database!(Author, operations: [:insert])
    Ash.create!(Post, %{likes: 4})
    assert [%{"ns" => %{"coll" => "posts"}}] = Enum.take(stream, 1)
  end

  test "group ownership, checkpoint, dead letter and replay" do
    opts = Sandbox.options(TestRepo)

    handler = fn _ ->
      assert :busy == Consumer.run!(Author, "A", fn _ -> :ok end, limit: 1)
      {:dead_letter, "invalid"}
    end

    task = Task.async(fn -> Consumer.run!(Author, "A", handler, limit: 1, lease_ms: 2400) end)
    wait_owner(opts, 200)
    Process.sleep(2600)
    Ash.create!(Author, %{name: "a"})
    assert :ok = Task.await(task)
    assert %{"reason" => "invalid"} = Mongo.find_one(TestRepo, "__ash_dead_letters", %{}, opts)
    Ash.create!(Author, %{name: "b"})

    assert_raise RuntimeError, ~r/unacknowledged/, fn ->
      Consumer.run!(Author, "A", fn _ -> :error end, limit: 1)
    end

    assert :ok =
             Consumer.run!(
               Author,
               "A",
               fn event ->
                 assert event.data.name == "b"
                 :ok
               end,
               limit: 1
             )
  end

  defp wait_owner(_, 0), do: flunk("missing group")

  defp wait_owner(opts, n) do
    unless Mongo.find_one(TestRepo, "__ash_consumers", %{"owner" => %{"$exists" => true}}, opts) do
      Process.sleep(10)
      wait_owner(opts, n - 1)
    end
  end
end
