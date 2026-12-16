# Expressions and atomic updates

See the [MongoDB manual on array mapping](https://www.mongodb.com/docs/manual/reference/operator/aggregation/map/).

Use these functions inside `Ash.Query.filter/2`, `expr/1` calculations or atomic
changes. Names such as `lines` refer to resource attributes. Use `^` for bound
Elixir values. The functions execute on MongoDB. They cannot be called
as ordinary Elixir functions.

## Array expressions

`lines` is an array of maps, `tags` an array of strings and `scores` an array of integers.
Array operators treat missing or null input arrays as empty.

| Example | Result |
| --- | --- |
| `contains_all(tags, ["red", "sale"])` | Boolean, ignoring order and duplicate requirements |
| `elem_match(lines, item_field("qty") > 1)` | Boolean, true when one element satisfies the predicate |
| `item_field(["product", "sku"])` | Current element's nested value. Use `item_field([])` for the entire element |
| `array_any(scores, item_field([]) > 10)` | Boolean, false for an empty array |
| `array_every(scores, item_field([]) > 0)` | Boolean, true for an empty array |
| `array_filter(lines, item_field("qty") > 0)` | Array of matching items |
| `array_remove_where(lines, item_field("qty") == 0)` | Array without matching items |
| `array_map(lines, item_field("sku"))` | Array of projected values |
| `array_sum(lines, item_field("qty"))` | Numeric sum |
| `array_append(tags, "sale")` | Array with a value added at the end |
| `array_add_unique(tags, "sale")` | Array unchanged if the value is already present |
| `array_remove(tags, "sale")` | Array without any equal values |
| `array_replace_at(tags, 0, "sale")` | Array with its first value replaced if present |
| `array_patch_where(lines, "sku", "A", %{"qty" => 2})` | Array of maps updated wherever the SKU matches |
| `array_push_bounded(tags, "sale", -3)` | Last three strings after appending |
| `array_push_sorted(scores, 42, -1, 3)` | Highest three scores after insertion. Direction is literal `1` or `-1` |

## Maps and scalar expressions

Use literal path segments to address keys, including names containing periods.
See [MongoDB $setField](https://www.mongodb.com/docs/manual/reference/operator/aggregation/setField/).

| Example | Result |
| --- | --- |
| `missing(details)` | Boolean, true only when the BSON field is absent |
| `bson_type(details)` | BSON type name as a string, including `"missing"` and `"null"` |
| `map_put(details, ["shipping", "zip"], "10001")` | Map with a nested value set |
| `map_remove(details, "temporary")` | Map without the specified key |
| `merge_objects(details, %{"paid" => true})` | Shallow merge with right-hand values winning |
| `atomic_max(score, 10)` | Larger value, enforcing a lower bound |
| `atomic_min(score, 100)` | Smaller value, enforcing an upper bound |
| `bit_and(flags, 3)` | Integer retaining only the masked bits |
| `bit_or(flags, 4)` | Integer with the indicated bit set |
| `bit_xor(flags, 4)` | Integer with the indicated bit toggled |
| `bit_not(flags)` | Integer bitwise complement |

## Text, vector and spatial expressions

| Example | Result |
| --- | --- |
| `like(title, "Book%")` | Case-sensitive boolean match. `%` matches any sequence and `_` a single character |
| `ilike(title, "book%")` | Case-insensitive boolean match |
| `trigram_similarity(title, "book")` | Numeric similarity score |
| `vector_l2_distance(embedding, [1.0, 0.0])` | Euclidean distance |
| `vector_cosine_distance(embedding, [1.0, 0.0])` | Cosine distance |
| `geo_within(point, ^polygon)` | Boolean containment in a Polygon or MultiPolygon |
| `geo_intersects(point, ^shape)` | Boolean intersection with GeoJSON geometry |
| `geo_distance(point, ^origin)` | Distance between points in metres |

Use spatial predicates as direct filters. See [search and reports](reports.md)
for indexed alternatives to calculating distances for every row.

## Atomic document updates

Use typed action arguments and `cast_atomic?: false` for these changes. Ash's built-in array and map types reject nonliteral atomic casts. Validate the inputs on the action because this option skips the normal atomic type checks.

```elixir
update :patch do
  argument :tag, :string, allow_nil?: false
  change atomic_update(:tags, expr(array_add_unique(tags, ^arg(:tag))), cast_atomic?: false)
  change atomic_update(:details, expr(map_put(details, ["nested", "status"], "paid")), cast_atomic?: false)
  change atomic_update(:lines, expr(array_patch_where(lines, "sku", "A", %{"done" => true})), cast_atomic?: false)
end
```

`array_patch_where` merges a patch into every matching document. `array_replace_at(array, index, value)` uses zero-based positions and ignores out-of-bounds positions. `array_append` allows duplicates and `array_remove` removes all equal values. `map_remove` takes a key or key path. Null containers start empty. Map keys are literal. See [integration tests](https://github.com/codyps/ash_mongodb/blob/main/test/roadmap_test.exs) for stale inputs and bulk changes.

Sorted distinct list aggregates retain first occurrences in the requested order. Empty lists, counts and existence checks follow Ash ETS semantics and return `[]`, `0` and `false`. Numeric aggregates such as sum use their configured fallback on empty input.

Use `reference_messages(bookmarks: "remove bookmarks first")` on a parent or the belongs-to name on a child to customize errors. Nilification requires a nullable, non-key field. Primary key updates are rejected on every reference policy. Set `prefer_transaction?(false)` to opt out of Ash's default transaction preference or `write_retry_seconds(1)` to set the retry budget for adapter-managed transactions. Explicit Ash transactions retain their own boundaries.

### Embedded predicates and transformations

```elixir
require Ash.Query
import Ash.Expr

Order
|> Ash.Query.filter(elem_match(lines, item_field("price") > 4 and item_field("qty") > 1))
|> Ash.Query.calculate(:subtotal, :integer,
  expr(array_sum(lines, item_field("price") * item_field("qty"))))
|> Ash.read!()
```

Use `item_field([])` for the element itself or a literal list of keys for a nested path. Predicates run on one element at a time. Top-level scalar equality conditions on simple keys in arrays of maps use MongoDB’s indexable `$elemMatch`. Other conditions use aggregation expressions. `elem_match` and `array_any` are equivalent. `array_every` succeeds for empty arrays. Null arrays behave like empty arrays. Use `array_filter`, `array_remove_where`, `array_map` and `contains_all` to select or transform elements. `missing(details[:key])` distinguishes absent keys from BSON null. `bson_type` returns the MongoDB type name.

For atomic updates, `merge_objects` is a shallow merge with the right side winning. `array_push_bounded(tags, "new", -5)` retains the last five entries. `array_push_sorted(scores, 42, -1, 3)` keeps the three highest scores. Positive slice counts take the first entries. Use `atomic_min`, `atomic_max` or MongoDB 7 integer expressions `bit_and`, `bit_or`, `bit_xor` and `bit_not` for numeric changes. See [integration tests](https://github.com/codyps/ash_mongodb/blob/main/test/embedded_query_test.exs).

## Expression and storage boundaries

Use `like(name, "A_%")` or `ilike(name, ^pattern)` with literal or pinned SQL wildcard patterns. A backslash quotes the next character. `trigram_similarity/2` compares sets of padded word trigrams using MongoDB lowercasing. `vector_l2_distance/2` and `vector_cosine_distance/2` operate on Ash vectors stored as numeric arrays. Both compute exact distances per document. Unequal dimensions and cosine distance from a zero vector return nil. These expressions do not create or require a vector search index.

Composite Ash types store tuples as BSON documents using their declared component names and storage aliases. Use `point[:x]` in filters and `composite_type(%{x: amount, y: amount + 1}, Coordinates)` in calculations. Ash ranges support `range_contains`, `range_overlaps`, `range_adjacent`, `range_lower` and `range_upper`. UTC range boundaries use integer microseconds. Extracting an endpoint as a BSON date has millisecond precision.

In addition to arithmetic, comparisons and boolean logic, the compiler supports array membership, intersection and indexing, map paths, string search and splitting, nil-aware comparisons and date arithmetic. See [the extended integration tests](https://github.com/codyps/ash_mongodb/blob/main/test/extended_test.exs) for examples. MongoDB dates retain millisecond precision. The tests cover UTC and naive timestamps, dates, decimals, arrays, maps, UUIDs and scalar attributes.

Standalone calculations can use a collectionless aggregation. Supported `type` expressions such as `type(amount, :string)` use database conversions. Literal equality, membership, substring, prefix and suffix checks on a left-hand `:ci_string` field use escaped, case-insensitive MongoDB regular expressions. Sorting and field-to-field comparisons still use MongoDB lowercasing with ASCII semantics. For case-insensitive unique indexes, set `identity_collations(unique_handle: %{"locale" => "en", "strength" => 2})` in the MongoDB block and migrate the index. Strength 2 distinguishes accents, while strength 1 also folds accents for English. This option applies to unique indexes and upsert conflict lookup only. Use unconditional scalar keys including at least one string (all string components share the collation) on a non-temporal resource without attribute tenancy. Bulk upserts use input order for collated keys. Trusted expression fragments can use a single operator and placeholders, for example `fragment("$abs(?)", score)`. Keep operator templates in application code.

Unsupported functions and casts can raise. A manual relationship needs an explicit database predicate for query use. Use `parent(parent(score))` to access a grandparent attribute in nested lookups. Document-local atomic updates run in a MongoDB update pipeline. Atomic updates and conflict upserts can also use relationships, aggregates and `exists()`. The adapter evaluates joined assignments against a transaction snapshot before applying any changes to the selected documents. It retains target IDs, old documents and assignments in memory. Keep these batches bounded. See [joined write examples](https://github.com/codyps/ash_mongodb/blob/main/test/joined_write_test.exs). A tagged conversion error aborts a failing atomic validation and lets the adapter recover the Ash exception from the original expression. Unrecognized errors propagate from the driver. MongoDB must preserve the tag in its error message for this translation to work.
