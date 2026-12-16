defmodule TestDomain do
  use Ash.Domain, validate_config_inclusion?: false

  resources do
    resource(Author)
    resource(Post)
    resource(Follow)
  end
end

defmodule Author do
  use Ash.Resource, domain: TestDomain, data_layer: AshMongoDB.DataLayer

  mongodb do
    repo(TestRepo)
    collection("authors")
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

    update :bump do
      change(atomic_update(:score, expr(score + 2)))
    end
  end

  relationships do
    has_many(:posts, Post)

    many_to_many :following, Author do
      through(Follow)
      source_attribute_on_join_resource(:from_id)
      destination_attribute_on_join_resource(:to_id)
    end
  end

  aggregates do
    count(:post_count, :posts)
    count(:friends, :following)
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

  actions do
    default_accept(:*)
    defaults([:read, :create])
  end
end
