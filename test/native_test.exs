defmodule NativeTest do
  use ExUnit.Case, async: true
  require Ash.Query
  alias AshMongoDB.{Native, Schema, Sandbox}

  setup do
    :ok = Sandbox.checkout()
    :ok = Schema.ensure_indexes(Place)
  end

  defp place(title, x),
    do: Ash.create!(Place, %{title: title, point: %{"type" => "Point", "coordinates" => [x, 0]}})

  test "BSON keys and lazy multi-batch cursor" do
    p = place("A", 0)
    assert %BSON.ObjectId{} = p.id
    assert Ash.get!(Place, to_string(p.id)).id == p.id
    assert {:error, _} = Ash.get(Place, "invalid")
    q = Place |> Ash.Query.sort(:title)
    stream = Native.raw_stream!(q, batch_size: 1)
    place("B", 1)
    place("C", 2)
    assert Enum.map(stream, & &1.title) == ["A", "B", "C"]
    assert [p.id] == Enum.map(Enum.take(stream, 1), & &1.id)
    assert_raise ArgumentError, fn -> Native.raw_stream!(ScopedItem) end
  end

  test "text and spherical proximity through Ash" do
    place("River", 0)
    place("River crossing", 2)
    place("Bridge", 0.001)
    [first, second] = Native.near(Place, :point, {0, 0}, max_distance: 200) |> Ash.read!()
    assert first.calculations.distance_meters == 0
    assert_in_delta second.calculations.distance_meters, 111.3, 0.5
    assert {:error, _} = Ash.create(Place, %{title: "bad", point: {200, 91}})
    assert Ash.count!(Native.text(Place, "River")) == 2

    assert [%{title: "River"}] =
             Native.text(Place, "River") |> Ash.Query.filter(title == "River") |> Ash.read!()

    assert [%{title: "River"}, %{title: "Bridge"}] =
             Native.near(Place, :point, {0, 0}, max_distance: 200) |> Ash.read!()
  end

  test "vector stage precedes filters" do
    q = Native.vector(Measurement, :embedding, "emb", [0.0, 1.0], 5, 50)

    assert {:ok, [%{"$vectorSearch" => %{"numCandidates" => 50, "limit" => 5}} | _]} =
             AshMongoDB.pipeline(q)
  end

  @tag timeout: 10000
  test "change cursor returns resumable notifications" do
    changes = Native.watch!(Place)
    p = place("First", 0)

    assert [
             %Ash.Notifier.Notification{
               data: %{title: "First"},
               metadata: %{operation: "insert", resume_token: token}
             }
           ] = Enum.take(changes, 1)

    Ash.update!(p, %{title: "Updated"})

    assert [%{data: %{title: "Updated"}}] =
             Native.watch!(Place, resume_after: token) |> Enum.take(1)

    assert_raise ArgumentError, fn -> Native.watch!(ScopedItem) end
  end

  @tag timeout: 10000
  test "authorized change records and paginated streams respect row and field policies" do
    actor = %{id: Ash.UUID.generate()}
    feed = Native.watch_records!(AuditItem, actor: actor)

    for value <- [-1, 1, 2] do
      Ash.create!(AuditItem, %{value: value, guarded: "hidden"}, authorize?: false)
    end

    assert [%{value: 1, guarded: %Ash.ForbiddenField{}}, %{value: 2}] = Enum.take(feed, 2)

    stream =
      AuditItem
      |> Ash.Query.sort(:value)
      |> Ash.stream!(actor: actor, authorize?: true, batch_size: 1)

    assert [%{value: 1, guarded: %Ash.ForbiddenField{}}, %{value: 2}] = Enum.to_list(stream)

    assert_raise ArgumentError, fn ->
      Native.watch_records!(AuditItem, actor: actor, authorize?: false)
    end
  end

  test "windows use filtered input before paging" do
    for i <- 1..5, do: Ash.create!(FastItem, %{id: i, value: i})

    q =
      FastItem
      |> Ash.Query.filter(id > 1)
      |> Native.window(:running, :sum, :id, field: :value)
      |> Ash.Query.sort(:id)
      |> Ash.Query.offset(1)
      |> Ash.Query.limit(2)

    assert [5, 9] == Enum.map(Ash.read!(q), & &1.calculations.running)

    assert [1, 2, 3, 4, 5] ==
             Native.window(FastItem, :position, :rank, {:value, :desc})
             |> Ash.Query.sort(value: :desc)
             |> Ash.read!()
             |> Enum.map(& &1.calculations.position)
  end

  test "Atlas search and vector score projection" do
    assert {:ok,
            [%{"$search" => _}, %{"$set" => %{"__ash_score" => %{"$meta" => "searchScore"}}} | _]} =
             AshMongoDB.pipeline(Native.atlas(Place, :title, "titles", "river"))

    assert {:ok, [%{"$vectorSearch" => %{"filter" => %{"amount" => 3}}} | _]} =
             AshMongoDB.pipeline(
               Native.vector(Measurement, :embedding, "emb", [1.0, 0.0], 2, 50,
                 filter: [amount: 3]
               )
             )
  end
end
