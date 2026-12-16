defmodule FeedTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.Feed
  @moduletag timeout: 15000
  setup do
    :ok = AshMongoDB.Sandbox.checkout()
  end

  test "resume from the acknowledged event and replay unacknowledged changes" do
    stream = Feed.resume!(Author, "billing")
    Ash.create!(Author, %{name: "first"})
    [one] = Enum.take(stream, 1)
    assert :ok = Feed.acknowledge("billing", one)
    Ash.create!(Author, %{name: "second"})

    for _ <- 1..2 do
      assert [%{data: %{name: "second"}}] = Enum.take(Feed.resume!(Author, "billing"), 1)
    end
  end

  test "a subscriber only gets removals for IDs that were visible" do
    feed = Feed.subscribe!(AuditItem, actor: %{id: 1})
    hidden = Ash.create!(AuditItem, %{value: -1}, authorize?: false)
    Ash.destroy!(hidden, authorize?: false)
    visible = Ash.create!(AuditItem, %{value: 2, guarded: "private"}, authorize?: false)
    id = visible.id

    assert [{:record, %{id: ^id, guarded: %Ash.ForbiddenField{}}}, {:removed, %{id: ^id}}] =
             feed
             |> Stream.each(fn
               {:record, _} -> Ash.destroy!(visible, authorize?: false)
               _ -> :ok
             end)
             |> Enum.take(2)
  end
end
