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
end
