defmodule SandboxTest do
  use ExUnit.Case, async: true
  alias AshMongoDB.Sandbox

  test "independent checkouts, inherited tasks and explicit allowances" do
    assert_raise RuntimeError, fn -> Sandbox.options(TestRepo) end
    assert {:error, :not_owner} = Sandbox.checkin()
    assert {:error, :invalid_ownership} = Sandbox.allow(self(), self())
    :ok = Sandbox.checkout()
    assert {:error, :already_owned} = Sandbox.checkout()
    assert_raise RuntimeError, fn -> Sandbox.options(OtherRepo) end
    Ash.create!(Author, %{name: "parent"})
    assert 1 == Task.async(fn -> Ash.count!(Author) end) |> Task.await()
    parent = self()

    child =
      spawn_link(fn ->
        receive do
          :read -> send(parent, {:count, Ash.count!(Author)})
        end
      end)

    assert :ok = Sandbox.allow(parent, child)
    send(child, :read)
    assert_receive {:count, 1}, 2000

    assert 0 ==
             Task.async(fn ->
               :ok = Sandbox.checkout()
               Ash.count!(Author)
             end)
             |> Task.await()

    assert :ok = Sandbox.checkin()
    :ok = Sandbox.checkout()
    assert Ash.count!(Author) == 0
  end
end
