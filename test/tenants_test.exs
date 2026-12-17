defmodule TenantsTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.{Tenants, Sandbox, Migrations}
  @moduletag :tmp_dir
  setup do
    :ok = Sandbox.checkout()
  end

  test "register existing tenants, preview, apply and rerun", %{tmp_dir: path} do
    {:created, _} = Migrations.generate(TenantItem, path: path)
    for tenant <- ["a", "a", "b"], do: :ok = Tenants.register(TenantItem, tenant)
    assert ["a", "b"] == Tenants.list(TenantItem)

    assert [{"a", %{steps: [_]}}, {"b", %{steps: [_]}}] =
             Tenants.migrate_all(TenantItem, path: path, dry_run: true)

    Mix.Tasks.AshMongodb.Migrate.run([
      "--resource",
      "TenantItem",
      "--path",
      path,
      "--all-tenants"
    ])

    assert [{"a", {:applied, 0}}, {"b", {:applied, 0}}] =
             Tenants.migrate_all(TenantItem, path: path)

    assert :ok = Tenants.provision(TenantItem, "c", path: path)
    assert %{applied: 1} = Migrations.run(TenantItem, :status, path: path, tenant: "c")
    assert_raise ArgumentError, fn -> Tenants.list(Author) end
  end

  test "organization hooks provision after commit and retire without deleting data" do
    org = Ash.create!(Organization, %{})
    assert Tenants.list(TenantItem) == [org.id]
    item = Ash.create!(TenantItem, %{name: "x"}, tenant: org.id)
    assert {:error, _} = Ash.create(TenantItem, %{name: "x"}, tenant: org.id)
    Ash.destroy!(org)
    assert [] == Tenants.list(TenantItem)
    assert Ash.get!(TenantItem, item.id, tenant: org.id).name == "x"
  end
end
