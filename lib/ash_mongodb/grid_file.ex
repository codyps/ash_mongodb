defmodule AshMongoDB.GridFile do
  @moduledoc "A GridFS reference. Upload explicitly before creating the record. Deletion is explicit."
  use Ash.Type
  alias Mongo.GridFs.{Upload, Download, Bucket}
  alias AshMongoDB.Storage

  @enforce_keys [:id, :filename, :size]
  defstruct [:id, :filename, :size]
  def storage_type(_), do: :map
  def cast_input(nil, _), do: {:ok, nil}

  def cast_input(%__MODULE__{id: %BSON.ObjectId{}, filename: name, size: size} = file, _)
      when is_binary(name) and is_integer(size) and size >= 0,
      do: {:ok, file}

  def cast_input(_, _), do: :error

  def cast_stored(%{"id" => id, "filename" => name, "size" => size}, c),
    do: cast_input(%__MODULE__{id: id, filename: name, size: size}, c)

  def cast_stored(v, c), do: cast_input(v, c)
  def dump_to_native(nil, _), do: {:ok, nil}

  def dump_to_native(file, c) do
    with {:ok, ref} <- cast_input(file, c),
         do: {:ok, %{"id" => ref.id, "filename" => ref.filename, "size" => ref.size}}
  end

  def dump_to_embedded(nil, _), do: {:ok, nil}

  def dump_to_embedded(file, c) do
    with {:ok, doc} <- dump_to_native(file, c), do: {:ok, Map.put(doc, "id", to_string(file.id))}
  end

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

  def stream!(r, %__MODULE__{id: id}, opts \\ []) do
    case Download.open_download_stream(Storage.bucket(r, opts), id) do
      {:ok, stream} -> stream
      {:error, :length_is_zero} -> []
      {:error, reason} -> raise ArgumentError, "GridFS download failed: #{inspect(reason)}"
    end
  end

  def delete(r, %__MODULE__{id: id}, opts \\ []), do: Bucket.delete(Storage.bucket(r, opts), id)
end
