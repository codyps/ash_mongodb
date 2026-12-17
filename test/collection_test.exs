defmodule CollectionTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.Collection
  require Ash.Query

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    %{ctx: Collection.context(PolyNote, :photos)}
  end

  test "overlapping keys stay isolated through reads, aggregates, updates and destroy", %{
    ctx: ctx
  } do
    Ash.create!(PolyNote, %{id: 1, body: "default"})
    note = Ash.create!(PolyNote, %{id: 1, body: "photo"}, context: ctx)
    assert Ash.Resource.get_metadata(note, :mongo_collection) == :photos
    Ash.update!(note, %{body: "changed"})
    assert Ash.get!(PolyNote, 1).body == "default"
    loaded = Ash.get!(PolyNote, 1, context: ctx)
    assert loaded.body == "changed"
    Ash.destroy!(loaded)
    assert Ash.count!(PolyNote, context: ctx) == 0
    assert Ash.count!(PolyNote) == 1
    assert_raise ArgumentError, fn -> Collection.context(PolyNote, :other) end
  end

  test "bulk actions and write preview", %{ctx: ctx} do
    q = PolyNote |> Ash.Query.set_context(ctx)
    Ash.bulk_create!([%{id: 1}, %{id: 2}], PolyNote, :create, context: ctx)
    assert 2 == Ash.count!(q)
    assert 0 == Ash.count!(PolyNote)
    assert {:ok, %{collection: "photo_notes"}} = AshMongoDB.write_plan(q, :destroy)
    Ash.bulk_update!(q, :update, %{body: "updated"}, strategy: :atomic)
    assert ["updated", "updated"] == Enum.map(Ash.read!(q), & &1.body)
    Ash.bulk_destroy!(q, :destroy, %{}, strategy: :atomic)
    assert 0 == Ash.count!(q)
  end

  @tag :tmp_dir
  test "independent index history and routed upserts", %{ctx: ctx, tmp_dir: path} do
    alias AshMongoDB.Migrations
    {:created, _} = Migrations.generate(PolyNote, path: path)
    opts = [collection: :photos, path: path]
    assert %{collection: "photo_notes"} = Migrations.run(PolyNote, :up, [dry_run: true] ++ opts)
    assert {:applied, 1} = Migrations.run(PolyNote, :up, opts)
    assert %{applied: 0} = Migrations.run(PolyNote, :status, path: path)
    assert %{applied: 1, drift: []} = Migrations.run(PolyNote, :status, opts)
    Ash.create!(PolyNote, %{id: 1, body: "first"}, context: ctx)

    Ash.create!(PolyNote, %{id: 1, body: "second"},
      context: ctx,
      upsert?: true,
      upsert_fields: [:body]
    )

    assert Ash.get!(PolyNote, 1, context: ctx).body == "second"
    assert Ash.read!(PolyNote) == []
    assert {:rolled_back, 1} = Migrations.run(PolyNote, :down, opts)
  end

  test "relationship context scopes loads and exists", %{ctx: ctx} do
    photo = Ash.create!(Photo, %{})
    Ash.create!(PolyNote, %{id: 1, body: "unrelated", owner_id: photo.id})
    Ash.create!(PolyNote, %{id: 1, body: "mine", owner_id: photo.id}, context: ctx)
    assert [%{body: "mine"}] = Ash.load!(photo, :notes).notes
    assert [] == Photo |> Ash.Query.filter(exists(notes, body == "unrelated")) |> Ash.read!()
    assert [_] = Photo |> Ash.Query.filter(exists(notes, body == "mine")) |> Ash.read!()
  end
end
