# Run with mix run examples/inventory.exs against a disposable replica set.
Application.put_env(:ash, :default_string_length_count, :codepoints)
Application.put_env(:ash_mongodb, :sandbox, true)
{:ok, _} = Mongo.start_link(name: Shop.Mongo, url: System.fetch_env!("MONGODB_URL"))
{:ok, _} = AshMongoDB.Sandbox.start_link(repo: Shop.Mongo)
:ok = AshMongoDB.Sandbox.checkout()

defmodule Shop do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(Shop.Item)
  end
end

defmodule Shop.Item do
  use Ash.Resource, domain: Shop, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(Shop.Mongo)
    collection("items")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:sku, :string, public?: true, allow_nil?: false)
    attribute(:tags, {:array, :string}, public?: true, default: [])
  end

  identities do
    identity(:sku_key, [:sku])
  end

  actions do
    default_accept(:*)
    defaults([:read, :create])

    update :tag do
      argument(:value, :string, allow_nil?: false)

      change(
        atomic_update(:tags, expr(array_add_unique(tags, ^arg(:value))), cast_atomic?: false)
      )
    end
  end
end

try do
  :ok = AshMongoDB.Schema.ensure_indexes(Shop.Item)
  item = Ash.create!(Shop.Item, %{sku: "book"})
  tagged = Ash.update!(item, %{value: "sale"}, action: :tag)
  ["sale"] = tagged.tags

  unchanged =
    Ash.create!(Shop.Item, %{sku: "book", tags: ["sale"]},
      upsert?: true,
      upsert_identity: :sku_key,
      upsert_fields: [:tags]
    )

  false = AshMongoDB.upsert_changed?(unchanged)
  IO.inspect(AshMongoDB.write_result(unchanged))
after
  AshMongoDB.Sandbox.checkin()
end
