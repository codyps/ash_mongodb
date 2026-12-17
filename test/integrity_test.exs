defmodule IntegrityTest do
  use ExUnit.Case, async: true

  setup do
    :ok = AshMongoDB.Sandbox.checkout()
    %{folder: Ash.create!(Folder, %{})}
  end

  test "reject missing parents on insert and reassignment", %{folder: parent} do
    missing = Ash.UUID.generate()
    assert {:error, _} = Ash.create(FolderItem, %{folder_id: missing})
    item = Ash.create!(FolderItem, %{folder_id: parent.id})
    assert {:error, _} = Ash.update(item, %{folder_id: missing})
    assert Ash.get!(FolderItem, item.id).folder_id == parent.id
  end

  test "restriction rolls back cascades and permits deletion after unlink", %{folder: parent} do
    item = Ash.create!(FolderItem, %{folder_id: parent.id})
    bookmark = Ash.create!(FolderItem, %{bookmark_id: parent.id})
    assert {:error, _} = Ash.destroy(parent)
    assert Ash.get!(FolderItem, item.id)
    Ash.destroy!(bookmark)
    Ash.destroy!(parent)
    assert Ash.count!(FolderItem) == 0
  end

  test "bulk operations enforce both sides", %{folder: parent} do
    inputs = [%{folder_id: parent.id}, %{folder_id: Ash.UUID.generate()}]
    assert %{error_count: n} = Ash.bulk_create(inputs, FolderItem, :create, return_errors?: true)
    assert n > 0
    assert Ash.count!(FolderItem) == 0
    Ash.create!(FolderItem, hd(inputs))
    Ash.bulk_destroy!(Folder, :destroy, %{}, strategy: :atomic, return_errors?: true)
    assert Ash.count!(FolderItem) == 0
  end

  test "parent cannot disappear while a child is inserted", %{folder: parent} do
    assert {:ok, :done} =
             Ash.transaction(FolderItem, fn ->
               Ash.create!(FolderItem, %{bookmark_id: parent.id})
               task = Task.async(fn -> Ash.destroy(parent) end)
               assert {:error, conflict} = Task.await(task)
               assert Exception.message(conflict) =~ ~r/write ?conflict/i
               :done
             end)

    assert {:error, _} = Ash.destroy(parent)
    assert Ash.count!(FolderItem) == 1
  end

  test "nested restrictions roll back a whole tree before a successful cascade", %{folder: folder} do
    [first, second] = for _ <- 1..2, do: Ash.create!(FolderItem, %{folder_id: folder.id})
    for item <- [first, second], do: Ash.create!(FolderNote, %{item_id: item.id})
    pin = Ash.create!(FolderNote, %{pin_id: second.id})
    assert {:error, _} = Ash.destroy(folder)
    assert Ash.count!(Folder) == 1
    assert Ash.count!(FolderItem) == 2
    assert Ash.count!(FolderNote) == 3
    Ash.destroy!(pin)
    Ash.destroy!(folder)
    assert Ash.count!(FolderItem) == 0
    assert Ash.count!(FolderNote) == 0
  end

  test "self-referencing hierarchies allow trees and roll back cycles", %{folder: root} do
    child = Ash.create!(Folder, %{parent_id: root.id})
    root = Ash.update!(root, %{parent_id: child.id})
    assert {:error, err} = Ash.destroy(root)
    assert Exception.message(err) =~ "cyclic cascade"
    assert Ash.count!(Folder) == 2
    root = Ash.update!(root, %{parent_id: nil})
    Ash.destroy!(root)
    assert Ash.count!(Folder) == 0
  end

  test "composite identity selects exactly one parent on cascade and nilifies the whole reference" do
    :ok = AshMongoDB.Schema.ensure_indexes(Region)
    region = Ash.create!(Region, %{code: "A", zone: 1})
    Ash.create!(Region, %{code: "A", zone: 2})
    assert {:error, _} = Ash.create(Branch, %{region_code: "A", area: 3})
    assert {:error, _} = Ash.create(Branch, %{region_code: "A"})
    one = Ash.create!(Branch, %{region_code: "A", area: 1})
    two = Ash.create!(Branch, %{region_code: "A", area: 2})
    assert Ash.load!(one, :region).region.id == region.id
    assert [%{id: id}] = Ash.load!(region, :branches).branches
    assert id == one.id
    updated = Ash.update!(region, %{zone: 4, code: "B"})
    assert %{region_code: "B", area: 4} = Ash.get!(Branch, one.id)
    assert %{region_code: "A", area: 2} = Ash.get!(Branch, two.id)
    Ash.destroy!(updated)
    assert %{region_code: nil, area: nil} = Ash.get!(Branch, one.id)
    assert Ash.get!(Branch, two.id).area == 2
  end

  test "audit is bounded, detects external and incomplete references and plans without writing" do
    db = AshMongoDB.Sandbox.options(TestRepo)
    Ash.create!(Region, %{code: "x", zone: 3})
    Ash.create!(Branch, %{region_code: "x", area: 3})
    Ash.create!(Branch, %{})

    for zone <- [nil, 2, 4] do
      Mongo.insert_one!(
        TestRepo,
        "branches",
        %{"_id" => Ash.UUID.generate(), "region_code" => "x", "district" => zone},
        db
      )
    end

    assert [%{count: 3, sample_ids: [_], actions: actions}] =
             AshMongoDB.ReferenceAudit.plan(Branch, limit: 1)

    assert :nilify in actions
    assert 5 == Ash.count!(Branch)

    assert [%{count: 0, actions: []}] =
             AshMongoDB.ReferenceAudit.plan(Folder, relationships: [:parent])
  end

  test "a conflicting identity change rolls back its cascaded child writes" do
    :ok = AshMongoDB.Schema.ensure_indexes(Region)
    one = Ash.create!(Region, %{code: "a", zone: 1})
    Ash.create!(Region, %{code: "b", zone: 1})
    child = Ash.create!(Branch, %{region_code: "a", area: 1})
    assert {:error, _} = Ash.update(one, %{code: "b"})
    assert Ash.get!(Branch, child.id).region_code == "a"
    assert Ash.get!(Region, one.id).code == "a"
    assert [%{count: 0}] = AshMongoDB.ReferenceAudit.plan(Branch)
  end

  test "atomic query writes propagate mutable identities" do
    require Ash.Query
    :ok = AshMongoDB.Schema.ensure_indexes(Region)
    Ash.create!(Region, %{code: "a", zone: 2})
    child = Ash.create!(Branch, %{region_code: "a", area: 2})

    Region
    |> Ash.Query.filter(code == "a")
    |> Ash.bulk_update!(:update, %{code: "c"}, strategy: :atomic)

    assert Ash.get!(Branch, child.id).region_code == "c"
  end

  test "composite primary keys and audits respect attribute tenant isolation" do
    parent = Ash.create!(AreaKey, %{code: "x", number: 5}, tenant: "first")
    attrs = %{area_code: "x", area_number: 5}
    Ash.create!(AreaChild, attrs, tenant: "first")
    assert {:error, _} = Ash.create(AreaChild, attrs, tenant: "other")
    assert {:error, _} = Ash.destroy(parent, tenant: "first")

    Mongo.insert_one!(
      TestRepo,
      "area_children",
      %{"_id" => Ash.UUID.generate(), "area_code" => "x", "area_number" => 5, "org" => "other"},
      AshMongoDB.Sandbox.options(TestRepo)
    )

    assert [%{count: 0}] = AshMongoDB.ReferenceAudit.plan(AreaChild, tenant: "first")

    assert [%{count: 1, actions: [:restore_parent, :reassign]}] =
             AshMongoDB.ReferenceAudit.plan(AreaChild, tenant: "other")

    assert_raise ArgumentError, ~r/tenant is required/, fn ->
      AshMongoDB.ReferenceAudit.plan(AreaChild)
    end
  end
end
