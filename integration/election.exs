Code.require_file("../test/test_helper.exs", __DIR__)

defmodule ElectionTest do
  use ExUnit.Case
  @tag timeout: 120_000
  test "acknowledged records survive election and writes resume" do
    :ok = AshMongoDB.Sandbox.checkout()

    {:ok, %{"setName" => "election", "primary" => before, "hosts" => hosts}} =
      Mongo.command(TestRepo, [hello: 1], database: "admin")

    assert Enum.sort(hosts) == for(i <- 1..3, do: "127.0.0.1:2710#{i}")
    Application.put_env(:ash_mongodb, :write_concern, w: :majority)
    row = Ash.create!(FastItem, %{id: 42, value: 10})
    # Target only the disposable test primary. Stepdown can close the socket.
    port = List.last(String.split(before, ":"))

    System.cmd(
      "docker",
      ["exec", "db-#{port}", "mongosh", "--port", port, "--eval", "rs.stepDown(60)"],
      stderr_to_stdout: true
    )

    Process.sleep(12_000)

    assert {:ok, %{"primary" => after_election}} =
             Mongo.command(TestRepo, [hello: 1], database: "admin")

    refute after_election == before
    assert Ash.get!(FastItem, 42).value == 10
    assert Ash.update!(row, %{}, action: :bump).value == 11
  end
end
