defmodule DocumentMigrationTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.DocumentMigration, as: DM
  @moduletag :tmp_dir
  defp baseline(path) do
    {:created, file} = DM.generate(TenantItem, path: path)
    {plan, _} = Code.eval_file(file)

    old =
      plan.fields
      |> Map.delete(:value)
      |> Map.delete(:name)
      |> Map.put(:legacy, %{plan.fields.name | source: "old", type: Ash.Type.Integer})
      |> Map.put(:extra, %{plan.fields.name | source: "extra"})

    File.write!(file, inspect(%{plan | fields: old}))
  end

  test "CLI saves a baseline", %{tmp_dir: path} do
    Mix.Tasks.AshMongodb.GenerateDocuments.run(["TenantItem", "--path", path])
    assert :unchanged = DM.generate(TenantItem, path: path)
  end

  test "generate rename, conversion and default without guessing removals", %{tmp_dir: path} do
    baseline(path)
    opts = [path: path, rename: [legacy: :name]]

    assert {:preview,
            %{
              steps: [
                {:rename, "old", "name"},
                {:convert, "name", "string"},
                {:default, "value", 0},
                {:retain, "extra"}
              ]
            }} = DM.generate(TenantItem, [dry_run: true] ++ opts)

    assert {:created, _} = DM.generate(TenantItem, opts)
    assert :unchanged = DM.generate(TenantItem, path: path)
  end
end
