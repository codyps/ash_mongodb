defmodule AshMongoDB.GridFile do
  @moduledoc """
  A GridFS reference. Upload explicitly before creating the record. Deletion is explicit.

  Declare `attribute :attachment, AshMongoDB.GridFile`. Use the same tenant for all three operations. Clean up orphaned uploads if saving the reference fails.

  See [MongoDB GridFS](https://www.mongodb.com/docs/manual/core/gridfs/).
  """
  @typedoc "Reference to an uploaded file, with its length in bytes."
  @type t :: %__MODULE__{id: BSON.ObjectId.t(), filename: String.t(), size: non_neg_integer()}

  use Ash.Type
  alias Mongo.GridFs.{Upload, Download, Bucket}
  alias AshMongoDB.Storage

  @enforce_keys [:id, :filename, :size]
  defstruct [:id, :filename, :size]

  @doc """
  Return the Ash storage type for this attribute.

      AshMongoDB.GridFile.storage_type([])
  """
  @spec storage_type(keyword()) :: :map
  def storage_type(_), do: :map

  @doc """
  Accept an uploaded file reference with a BSON ID and byte length. Invalid values return `:error`.

      AshMongoDB.GridFile.cast_input(%AshMongoDB.GridFile{id: Mongo.object_id(), filename: "info", size: 0}, [])
  """
  @spec cast_input(term(), keyword()) :: {:ok, t() | nil} | :error
  def cast_input(nil, _), do: {:ok, nil}

  def cast_input(%__MODULE__{id: %BSON.ObjectId{}, filename: name, size: size} = file, _)
      when is_binary(name) and is_integer(size) and size >= 0,
      do: {:ok, file}

  def cast_input(_, _), do: :error

  @doc """
  Decode a stored BSON value. Ash calls this when reading the attribute.

      AshMongoDB.GridFile.cast_stored(document["value"], [])
  """
  @spec cast_stored(term(), keyword()) :: {:ok, t() | nil} | :error
  def cast_stored(%{"id" => id, "filename" => name, "size" => size}, c),
    do: cast_input(%__MODULE__{id: id, filename: name, size: size}, c)

  def cast_stored(v, c), do: cast_input(v, c)

  @doc """
  Convert a cast attribute to its MongoDB representation. Nil stays nil.

      {:ok, value} = AshMongoDB.GridFile.cast_input(%AshMongoDB.GridFile{id: Mongo.object_id(), filename: "info", size: 0}, [])
      AshMongoDB.GridFile.dump_to_native(value, [])
  """
  @spec dump_to_native(t() | nil, keyword()) :: {:ok, map() | nil} | :error
  def dump_to_native(nil, _), do: {:ok, nil}

  def dump_to_native(file, c) do
    with {:ok, ref} <- cast_input(file, c),
         do: {:ok, %{"id" => ref.id, "filename" => ref.filename, "size" => ref.size}}
  end

  def dump_to_embedded(nil, _), do: {:ok, nil}

  def dump_to_embedded(file, c) do
    with {:ok, doc} <- dump_to_native(file, c), do: {:ok, Map.put(doc, "id", to_string(file.id))}
  end

  @doc """
  Write an enumerable of binary chunks. Accepts `:tenant` and `:metadata`. Returns the reference to store in the resource.

      AshMongoDB.GridFile.upload!(Item, "notes.txt", ["first", "second"])
  """
  @spec upload!(Ash.Resource.t(), String.t(), Enumerable.t(), keyword()) :: t()
  def upload!(r, name, chunks, opts \\ []) when is_binary(name) do
    opts = Keyword.validate!(opts, [:tenant, :metadata])
    bucket = Storage.bucket(r, Keyword.take(opts, [:tenant]))
    upload = Upload.open_upload_stream(bucket, name, opts[:metadata])

    try do
      # Flush any complete chunks even if the last input is larger than a GridFS chunk.
      Stream.concat(chunks, [""]) |> Enum.into(upload)
      %{"length" => size} = Bucket.find_one(bucket, upload.id)
      %__MODULE__{id: upload.id, filename: name, size: size}
    rescue
      e ->
        Bucket.delete(bucket, upload.id)
        reraise e, __STACKTRACE__
    end
  end

  @doc """
  Read chunks lazily. An empty file returns an empty list.

      Item |> AshMongoDB.GridFile.stream!(file) |> Enum.into(<<>>)
  """
  @spec stream!(Ash.Resource.t(), t(), keyword()) :: Enumerable.t()
  def stream!(r, %__MODULE__{id: id}, opts \\ []) do
    case Download.open_download_stream(Storage.bucket(r, opts), id) do
      {:ok, stream} -> stream
      {:error, :length_is_zero} -> []
      {:error, reason} -> raise ArgumentError, "GridFS download failed: #{inspect(reason)}"
    end
  end

  @doc """
  Remove the file and chunks. This leaves any resource attributes pointing to it unchanged.

      AshMongoDB.GridFile.delete(Item, file)
  """
  @spec delete(Ash.Resource.t(), t(), keyword()) :: {:ok, Mongo.DeleteResult.t()}
  def delete(r, %__MODULE__{id: id}, opts \\ []), do: Bucket.delete(Storage.bucket(r, opts), id)
end
