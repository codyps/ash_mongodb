defmodule TestDomain do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(Author)
    resource(IntervalItem)
    resource(Region)
    resource(Branch)
    resource(AreaKey)
    resource(AreaChild)
    resource(AuthorView)
    resource(Asset)
    resource(AuthorSummary)
    resource(SummaryView)
    resource(Post)
    resource(Follow)
    resource(Entry)
    resource(TenantItem)
    resource(Organization)
    resource(PolyNote)
    resource(Photo)
    resource(ScopedItem)
    resource(ArchivedAuthor)
    resource(AuditItem)
    resource(PrivateAuditItem)
    resource(ReportItem)
    resource(Measurement)
    resource(VersionedPrice)
    resource(CatalogItem)
    resource(FastItem)
    resource(Place)
    resource(Inventory)
    resource(Handle)
    resource(Folder)
    resource(FolderItem)
    resource(FolderNote)
  end
end

defmodule HighPosts do
  use Ash.Resource.ManualRelationship
  @behaviour AshMongoDB.ManualRelationship
  require Ash.Query
  import Ash.Expr
  def mongo_filter(_), do: expr(author_id == parent(id) and likes > parent(score))

  def load(authors, _, context) do
    {:ok,
     Map.new(authors, fn a ->
       posts =
         context.query |> Ash.Query.filter(author_id == ^a.id and likes > ^a.score) |> Ash.read!()

       {a.id, posts}
     end)}
  end
end

defmodule SumField do
  @behaviour AshMongoDB.CustomAggregate
  def accumulator(r, opts), do: %{"$sum" => "$" <> AshMongoDB.Document.field(r, opts[:field])}
end

defmodule Author do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("authors")
    previous_values([:score])
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:name, :string, public?: true, allow_nil?: false)
    attribute(:score, :integer, public?: true, default: 0)
  end

  actions do
    default_accept(:*)
    defaults([:create, :update, :destroy])

    read :read do
      primary?(true)
      pagination(keyset?: true, required?: false)
    end

    read :combined_scores do
      prepare(fn q, _ ->
        Ash.Query.combination_of(q, [
          Ash.Query.Combination.base(filter: expr(score == 1)),
          Ash.Query.Combination.union_all(filter: expr(score <= 2))
        ])
      end)
    end

    read :cursor do
      pagination(keyset?: true, required?: true)
    end

    read :paged do
      pagination(offset?: true, keyset?: true, countable: true, required?: true)
    end

    update :guarded do
      change(
        atomic_update(
          :score,
          expr(
            if score > 2,
              do: error(Ash.Error.Changes.InvalidAttribute, field: :score, message: "too high"),
              else: score + 1
          )
        )
      )
    end

    update :copy_followed_score do
      change(atomic_update(:score, expr(sum(following, field: :score))))
    end

    create :refresh do
      upsert?(true)
      upsert_identity(:unique_name)
      upsert_fields([:score])
      change(atomic_update(:score, expr(total + upsert_conflict(:score))))
    end

    update :rescore do
      change(atomic_update(:score, expr(if exists(posts, likes > 1), do: total, else: 0)))
    end

    update :require_name do
      change(atomic_update(:name, expr(if score > 0, do: name, else: nil)))
    end

    update :subtract do
      argument(:by, :integer, allow_nil?: false)
      change(atomic_update(:score, expr(score - ^arg(:by))))
    end

    update :bump do
      change(atomic_update(:score, expr(score + 2)))
    end
  end

  relationships do
    has_many(:posts, Post)

    has_many :links, Follow do
      destination_attribute(:from_id)
    end

    has_many :linked_authors, Author do
      through([:links, :target])
    end

    has_many :high_posts, Post do
      manual(HighPosts)
    end

    many_to_many :following, Author do
      through(Follow)
      source_attribute_on_join_resource(:from_id)
      destination_attribute_on_join_resource(:to_id)
    end
  end

  aggregates do
    count(:post_count, :posts)
    custom(:custom_total, :posts, :integer, implementation: {SumField, field: :likes})
    count(:friends, :following)

    count :high_count, :posts do
      join_filter([:posts], expr(likes > parent(score)))
    end

    count :friend_posts, [:following, :posts] do
      join_filter([:following], expr(score > 2))
      join_filter([:following, :posts], expr(likes > 4))
    end

    sum(:total, :posts, :likes)
    exists(:has_posts, :posts)

    list :likes, :posts, :likes do
      sort(likes: :desc)
    end

    max(:best, :posts, :likes)

    count :popular, :posts do
      filter(expr(likes > 5))
    end
  end

  calculations do
    calculate(:double, :integer, expr(score * 2))
    calculate(:magnitude, :integer, expr(fragment("$abs(?)", score)))
    calculate(:label, :string, expr(string_downcase(name) <> "!"))
    calculate(:fallback, :integer, expr(score || 42))
  end

  identities do
    identity(:unique_name, [:name])
  end
end

defmodule Post do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("posts")
    indexes([[name: "by_author", key: [author_id: 1, likes: -1]]])
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:likes, :integer, public?: true)
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end

  relationships do
    belongs_to(:author, Author, public?: true)
  end
end

defmodule Follow do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("follows")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:from_id, :uuid, public?: true)
    attribute(:to_id, :uuid, public?: true)
  end

  relationships do
    belongs_to :target, Author do
      source_attribute(:to_id)
      define_attribute?(false)
    end
  end

  identities do
    identity(:edge, [:from_id, :to_id])
  end

  actions do
    default_accept(:*)
    defaults([:read, :create])
  end
end

defmodule Entry do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("entries")
  end

  attributes do
    attribute(:account, :string, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:number, :integer, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:amount, :integer, public?: true, default: 0)
    attribute(:tags, {:array, :string}, public?: true, default: [])
    attribute(:posted, :date, public?: true)
    attribute(:created, :utc_datetime, public?: true)
    attribute(:scheduled, :naive_datetime, public?: true)
    attribute(:price, :decimal, public?: true)
    attribute(:data, :map, public?: true)
    attribute(:active, :boolean, public?: true, default: true)
    attribute(:external, :string, public?: true)
    attribute(:handle, :ci_string, public?: true)
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])

    create :derived do
      change(atomic_set(:amount, expr(number * 10)))
    end

    create :add do
      upsert?(true)
      upsert_fields([:amount])
      change(atomic_update(:amount, expr(amount + upsert_conflict(:amount))))
    end

    create :highest do
      upsert?(true)
      upsert_fields([:amount])
      upsert_condition(expr(amount < upsert_conflict(:amount)))
    end
  end

  calculations do
    calculate(:tag_count, :integer, expr(length(tags)))
    calculate(:last_tag, :string, expr(at(tags, -1)))
    calculate(:summary, :string, expr(string_join(tags, "|")))
    calculate(:next_day, :date, expr(date_add(posted, 1, :day)))
    calculate(:next_month, :date, expr(date_add(posted, ^Duration.new!(month: 1))))
    calculate(:rounded, :decimal, expr(round(price, 1)))
    calculate(:country, :string, expr(get_path(data, [:origin, :country])))
    calculate(:remainder, :integer, expr(rem(amount, 3)))
    calculate(:position, :integer, expr(string_position(account, "b")))
    calculate(:amount_string, :string, expr(type(amount, :string)))
    calculate(:twice, :integer, expr(type(account, :integer) * 2))
    calculate(:nullable, :boolean, expr(contains(external, "abc") or amount > 3))
    calculate(:parts, {:array, :string}, expr(string_split(account, "-", trim?: true)))
    calculate(:chars, :integer, expr(string_length(string_trim(account))))
    calculate(:missing_tags, :integer, expr(count_nils(tags)))
    calculate(:negative, :integer, expr(-amount))
    calculate(:tomorrow, :date, expr(date_add(today(), 1, :day)))
    calculate(:midnight, :utc_datetime, expr(start_of_day(now())))
    calculate(:same, :boolean, expr(is_not_distinct_from(external, account)))
    calculate(:different, :boolean, expr(is_distinct_from(external, account)))
    calculate(:later, :utc_datetime_usec, expr(from_now(1, :day)))
    calculate(:earlier, :utc_datetime_usec, expr(ago(1, :day)))
  end

  identities do
    identity(:active_number, [:number], where: expr(active == true))
    identity(:external_id, [:external], nils_distinct?: true)
  end
end

defmodule TenantItem do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("items")
  end

  multitenancy do
    strategy(:context)
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:name, :string, public?: true, allow_nil?: false)
    attribute(:value, :integer, public?: true, default: 0)
  end

  identities do
    identity(:unique_name, [:name])
  end

  actions do
    default_accept(:*)
    defaults([:create, :read, :update, :destroy])
  end
end

defmodule ScopedItem do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("scoped")
  end

  multitenancy do
    strategy(:attribute)
    attribute(:org)
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:org, :string, allow_nil?: false)
    attribute(:name, :string, public?: true)
  end

  identities do
    identity(:unique_name, [:name])
  end

  actions do
    default_accept(:*)
    defaults([:create, :read, :update, :destroy])
  end
end

defmodule ArchivedAuthor do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(ArchiveRepo)
    collection("authors")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:name, :string, public?: true)
  end

  actions do
    default_accept(:*)
    defaults([:read, :create])
  end
end

defmodule PrivateAuditItem do
  use Ash.Resource,
    domain: TestDomain,
    data_layer: AshMongoDB.DataLayer,
    authorizers: [Ash.Policy.Authorizer]

  mongodb do
    repo(TestRepo)
    collection("private_audit_items")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:value, :integer, public?: true)
    attribute(:internal, :string, default: "private-policy-marker")
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update])
  end

  policies do
    policy always() do
      authorize_if(always())
    end
  end

  field_policies do
    private_fields(:hide)

    field_policy :value do
      authorize_if(always())
    end
  end
end

defmodule AuditItem do
  use Ash.Resource,
    domain: TestDomain,
    data_layer: AshMongoDB.DataLayer,
    authorizers: [Ash.Policy.Authorizer]

  mongodb do
    repo(TestRepo)
    collection("audit_items")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:lookup, :string, public?: true)
    attribute(:secret, :string, public?: true, sensitive?: true)
    attribute(:guarded, :string, public?: true)
    attribute(:conditional, :string, public?: true)
    attribute(:restricted, :string, public?: true)
    attribute(:internal, :string, default: "hidden")
    attribute(:value, :integer, public?: true, source: :stored)
  end

  identities do
    identity(:lookup_key, [:lookup])
  end

  actions do
    default_accept(:*)
    defaults([:create, :update, :destroy])

    update :promote do
      change(atomic_update(:value, expr(value + 1)))
      change(set_attribute(:internal, "revised"))
    end

    create :higher do
      upsert?(true)
      upsert_identity(:lookup_key)
      upsert_fields([:value, :guarded, :conditional])
      upsert_condition(expr(value < upsert_conflict(:value)))
    end

    read :read do
      primary?(true)
      pagination(keyset?: true, required?: false)
    end
  end

  policies do
    policy action_type(:read) do
      authorize_if(expr(value >= 0))
    end

    policy always() do
      authorize_if(always())
    end
  end

  field_policies do
    field_policy :conditional do
      authorize_if(expr(value == ^actor(:level)))
    end

    field_policy :restricted do
      authorize_if(actor_attribute_equals(:admin, true))
    end

    field_policy :guarded do
      forbid_if(always())
    end

    field_policy :* do
      authorize_if(always())
    end
  end
end

defmodule Coordinates do
  use Ash.Type
  def storage_type(_), do: :map
  def composite?(_), do: true
  def composite_types(_), do: [{:x, :east, :integer, []}, {:y, :integer, []}]
  def cast_input(%{x: _, y: _} = v, _), do: {:ok, v}
  def cast_input(nil, _), do: {:ok, nil}
  def cast_input(_, _), do: :error
  def dump_to_native(%{x: x, y: y}, _), do: {:ok, {x, y}}
  def dump_to_native(nil, _), do: {:ok, nil}
  def cast_stored({x, y}, _), do: {:ok, %{x: x, y: y}}
  def cast_stored(nil, _), do: {:ok, nil}
end

defmodule Measurement do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("measurements")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:point, Coordinates, public?: true)
    attribute(:embedding, :vector, public?: true, constraints: [dimensions: 2])

    attribute(:span, :range,
      public?: true,
      constraints: [inner_type: :integer, allow_empty?: true]
    )

    attribute(:amount, :integer, public?: true)
  end

  calculations do
    calculate(
      :computed,
      Coordinates,
      expr(composite_type(%{x: amount, y: amount + 1}, Coordinates))
    )

    calculate(:l2, :float, expr(vector_l2_distance(embedding, [1.0, 0.0])))
    calculate(:cosine, :float, expr(vector_cosine_distance(embedding, [1.0, 0.0])))
    calculate(:lo, :integer, expr(range_lower(span)))
    calculate(:hi, :integer, expr(range_upper(span)))
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule VersionedPrice do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("versioned_prices")
  end

  temporal do
    strategy(:context)
    attribute(:valid_at)
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:sku, :string, public?: true, allow_nil?: false)
    attribute(:price, :integer, public?: true)
  end

  identities do
    identity(:unique_sku, [:sku])
  end

  actions do
    default_accept([:sku, :price])
    defaults([:read, :create, :update, :destroy])

    update :bump do
      change(atomic_update(:price, expr(price + 1)))
    end
  end
end

defmodule CatalogItem do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("catalog_items")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:sku, :string, public?: true)
  end

  relationships do
    has_many :prices, VersionedPrice do
      temporal_keys({nil, :valid_at})
      source_attribute(:sku)
      destination_attribute(:sku)
    end
  end

  aggregates do
    sum(:total, :prices, :price)
  end

  actions do
    default_accept(:*)
    defaults([:create, :read])
  end
end

defmodule FastItem do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("fast")
    shard_key(id: 1)
    validate_documents?(true)
    track_updates?(false)
    previous_values([])
  end

  attributes do
    attribute(:id, :integer, public?: true, primary_key?: true, allow_nil?: false)
    attribute(:value, :integer, public?: true)
  end

  actions do
    default_accept(:*)
    defaults([:create, :read, :update, :destroy])

    update :bump do
      change(atomic_update(:value, expr(value + 1)))
    end
  end
end

defmodule Place do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("places")

    indexes([
      [name: "place_text", key: [title: "text"]],
      [name: "place_geo", key: [point: "2dsphere"]]
    ])
  end

  attributes do
    attribute(:id, AshMongoDB.ObjectId,
      primary_key?: true,
      public?: true,
      allow_nil?: false,
      default: &Mongo.object_id/0
    )

    attribute(:title, :string, public?: true, allow_nil?: false)
    attribute(:point, AshMongoDB.Point, public?: true)
  end

  actions do
    default_accept([:title, :point])
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule Folder do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("folders")
    on_delete(items: :cascade, bookmarks: :restrict, children: :cascade, links: :nilify)
    reference_messages(bookmarks: "remove the bookmarks first")
    references([:parent])
  end

  attributes do
    uuid_primary_key(:id)
  end

  relationships do
    belongs_to(:parent, Folder, public?: true)

    has_many :children, Folder do
      destination_attribute(:parent_id)
    end

    has_many :links, FolderItem do
      destination_attribute(:link_id)
    end

    has_many :items, FolderItem do
      destination_attribute(:folder_id)
    end

    has_many :bookmarks, FolderItem do
      destination_attribute(:bookmark_id)
    end
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule FolderItem do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("folder_items")
    references([:folder, :bookmark, :link])
    on_delete(notes: :cascade, pins: :restrict)
  end

  attributes do
    uuid_primary_key(:id)
  end

  relationships do
    belongs_to(:folder, Folder, public?: true)
    belongs_to(:bookmark, Folder, public?: true)
    belongs_to(:link, Folder, public?: true)

    has_many :notes, FolderNote do
      destination_attribute(:item_id)
    end

    has_many :pins, FolderNote do
      destination_attribute(:pin_id)
    end
  end

  actions do
    default_accept(:*)
    defaults([:create, :read, :update, :destroy])
  end
end

defmodule Handle do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("handles")
    identity_collations(unique_handle: %{"locale" => "en", "strength" => 2})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:handle, :string, public?: true, allow_nil?: false)
    attribute(:score, :integer, public?: true)
  end

  identities do
    identity(:unique_handle, [:handle])
  end

  actions do
    default_accept(:*)
    defaults([:create, :read, :update, :destroy])

    create :guarded do
      upsert?(true)
      upsert_identity(:unique_handle)
      upsert_fields([:score])
      upsert_condition(expr(handle == "Alpha"))
    end
  end
end

defmodule FolderNote do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("folder_notes")
    references([:item, :pin])
  end

  attributes do
    uuid_primary_key(:id)
  end

  relationships do
    belongs_to(:item, FolderItem, public?: true)
    belongs_to(:pin, FolderItem, public?: true)
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule Inventory do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("inventory")
    ttl(expires: 0)
    wildcard_indexes(details_keys: :details)
    validate_documents?(true)
    prefer_transaction?(false)
    write_retry_seconds(1)
    identity_collations(unique_item: %{"locale" => "en", "strength" => 2})
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:expires, :utc_datetime, public?: true)
    attribute(:state, :atom, public?: true, constraints: [one_of: [:active, :closed]])

    attribute(:nested, :map,
      public?: true,
      constraints: [fields: [count: [type: :integer, allow_nil?: false, constraints: [min: 0]]]]
    )

    attribute(:label, :string, public?: true, constraints: [max_length: 12])
    attribute(:zone, :integer, public?: true)
    attribute(:revision, :integer, default: 1, allow_nil?: false)
    attribute(:tags, {:array, :string}, public?: true, default: [])
    attribute(:details, :map, public?: true, default: %{})
    attribute(:lines, {:array, :map}, public?: true, default: [])
  end

  identities do
    identity(:unique_item, [:label, :zone])
    identity(:reserved_label, [:label], where: expr(zone == 17 or zone == 18))
  end

  actions do
    default_accept(:*)
    defaults([:create, :read, :destroy, :update])

    update :prune do
      change(
        atomic_update(:lines, expr(array_remove_where(lines, item_field("price") > 4)),
          cast_atomic?: false
        )
      )

      change(atomic_update(:tags, expr(array_push_sorted(tags, "c", -1, 2)), cast_atomic?: false))

      change(
        atomic_update(:details, expr(merge_objects(details, %{"done" => true})),
          cast_atomic?: false
        )
      )

      change(atomic_update(:revision, expr(bit_or(revision, 4))))
    end

    update :patch do
      argument(:tag, :string, allow_nil?: false)
      change(atomic_update(:tags, expr(array_add_unique(tags, ^arg(:tag))), cast_atomic?: false))

      change(
        atomic_update(:details, expr(map_put(details, ["nested", "status"], ^arg(:tag))),
          cast_atomic?: false
        )
      )

      change(
        atomic_update(:lines, expr(array_patch_where(lines, "sku", "A", %{"done" => true})),
          cast_atomic?: false
        )
      )
    end

    update :append do
      change(atomic_update(:tags, expr(array_append(tags, "extra")), cast_atomic?: false))
    end

    update :replace do
      change(atomic_update(:tags, expr(array_replace_at(tags, 0, "first")), cast_atomic?: false))
      change(atomic_update(:details, expr(map_remove(details, "nested")), cast_atomic?: false))
    end

    update :remove do
      change(atomic_update(:tags, expr(array_remove(tags, "extra")), cast_atomic?: false))
    end

    update :edit do
      change(optimistic_lock(:revision))
    end
  end
end

for {resource, source, mode, collection} <- [
      {AuthorView, Author, :view, "visible_authors"},
      {AuthorSummary, Author, :materialized, "author_summary"},
      {SummaryView, AuthorSummary, :view, "summary_view"}
    ] do
  defmodule resource do
    use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer
    @source source
    @mode mode
    @collection collection
    mongodb do
      repo(TestRepo)
      collection(@collection)

      read_model(
        source: @source,
        mode: @mode,
        pipeline: [%{"$match" => %{"score" => %{"$gt" => 0}}}, %{"$project" => %{"score" => 1}}]
      )
    end

    attributes do
      uuid_primary_key(:id)
      attribute(:score, :integer, public?: true)
    end

    actions do
      defaults([:read])
    end
  end
end

defmodule Asset do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("assets")
    collection_options(collation: %{locale: "en", strength: 2})

    document_upgrades([
      [%{"$set" => %{"title" => "$legacy"}}, %{"$unset" => "legacy"}],
      [%{"$set" => %{"title" => %{"$toUpper" => "$title"}}}]
    ])

    shard_key(id: 1)
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:file, AshMongoDB.GridFile, public?: true)
    attribute(:title, :string, public?: true)
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule ReportItem do
  use Ash.Resource,
    domain: TestDomain,
    data_layer: AshMongoDB.DataLayer,
    authorizers: [Ash.Policy.Authorizer]

  mongodb do
    repo(TestRepo)
    collection("report_items")
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:owner, :integer, public?: true)
    attribute(:amount, :integer, public?: true, source: :stored)
  end

  actions do
    default_accept(:*)
    defaults([:create, :read])
  end

  policies do
    policy action_type(:read) do
      authorize_if(expr(owner == ^actor(:id)))
    end
  end
end

defmodule IntervalItem do
  import Ash.Expr
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("intervals")
    validate_documents?(true)

    check_constraints(
      positive: [check: expr(low >= 0)],
      ordered: [check: expr(low <= high), fields: [:high], message: "must cover low"]
    )
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:low, :integer, public?: true, allow_nil?: false)
    attribute(:high, :integer, public?: true, allow_nil?: false, source: :upper)
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule Region do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("regions")
    on_delete(branches: :nilify)
    on_update(branches: :cascade)
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:code, :string, public?: true, allow_nil?: false)
    attribute(:zone, :integer, public?: true, allow_nil?: false)
  end

  identities do
    identity(:code_zone, [:code, :zone])
  end

  relationships do
    has_many :branches, Branch do
      source_attribute(:code)
      destination_attribute(:region_code)
      filter(expr(area == parent(zone)))
    end
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule Branch do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("branches")
    references([:region])
    reference_fields(region: [area: :zone])
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:area, :integer, public?: true, source: :district)
  end

  relationships do
    belongs_to :region, Region do
      source_attribute(:region_code)
      filter(expr(zone == parent(area)))
      destination_attribute(:code)
      attribute_type(:string)
      public?(true)
    end
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :update, :destroy])
  end
end

defmodule Organization do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("organizations")
  end

  attributes do
    uuid_primary_key(:id)
  end

  actions do
    defaults([:read])

    create :create do
      primary?(true)
      change({AshMongoDB.Tenants.Lifecycle, resources: [TenantItem], attribute: :id})
    end

    destroy :destroy do
      require_atomic?(false)
      primary?(true)
      change({AshMongoDB.Tenants.Lifecycle, resources: [TenantItem], attribute: :id})
    end
  end
end

defmodule Photo do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("photos")
  end

  attributes do
    uuid_primary_key(:id)
  end

  relationships do
    has_many :notes, PolyNote do
      destination_attribute(:owner_id)
      relationship_context(%{data_layer: %{mongo_collection: :photos}})
    end
  end

  actions do
    defaults([:read, :create])
  end
end

defmodule PolyNote do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("notes")
    collections(posts: "post_notes", photos: "photo_notes")
  end

  attributes do
    attribute(:id, :integer, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:body, :string, public?: true)
    attribute(:owner_id, :uuid, public?: true)
  end

  identities do
    identity(:unique_body, [:body])
  end

  actions do
    default_accept(:*)
    defaults([:read, :create, :destroy])

    update :update do
      primary?(true)
      accept([:body])
    end
  end
end

defmodule AreaKey do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("area_keys")
    on_delete(children: :restrict)
  end

  multitenancy do
    strategy(:attribute)
    attribute(:org)
  end

  attributes do
    attribute(:org, :string, allow_nil?: false)
    attribute(:code, :string, primary_key?: true, allow_nil?: false, public?: true)
    attribute(:number, :integer, primary_key?: true, allow_nil?: false, public?: true)
  end

  relationships do
    has_many :children, AreaChild do
      source_attribute(:code)
      destination_attribute(:area_code)
      filter(expr(area_number == parent(number)))
    end
  end

  actions do
    default_accept(:*)
    defaults([:create, :read, :destroy])
  end
end

defmodule AreaChild do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("area_children")
    references([:area])
    reference_fields(area: [area_number: :number])
  end

  multitenancy do
    strategy(:attribute)
    attribute(:org)
  end

  attributes do
    uuid_primary_key(:id)
    attribute(:org, :string, allow_nil?: false)
    attribute(:area_number, :integer, public?: true, allow_nil?: false)
  end

  relationships do
    belongs_to :area, AreaKey do
      source_attribute(:area_code)
      destination_attribute(:code)
      attribute_type(:string)
      public?(true)
      allow_nil?(false)
      filter(expr(number == parent(area_number)))
    end
  end

  actions do
    default_accept(:*)
    defaults([:create, :read])
  end
end
