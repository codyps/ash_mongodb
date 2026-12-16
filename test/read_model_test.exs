defmodule ReadModelTest do
  use ExUnit.Case, async: false
  alias AshMongoDB.{ReadModel, Sandbox}

  setup do
    :ok = Sandbox.checkout()
    %{a: Ash.create!(Author, %{name: "a", score: 3}), opts: Sandbox.options(TestRepo)}
  end

  test "Mix rebuild command resolves declared read models" do
    assert ExUnit.CaptureIO.capture_io(fn ->
             Mix.Tasks.AshMongodb.Rebuild.run(["SummaryView"])
           end) =~ "rebuilt AuthorSummary"

    assert [%{score: 3}] = Ash.read!(SummaryView)
    assert_raise Mix.Error, fn -> Mix.Tasks.AshMongodb.Rebuild.run([]) end
  end

  test "views check drift and materializations rebuild in dependency order", %{a: a, opts: opts} do
    assert {:ok, _} = ReadModel.migrate(AuthorView)
    assert {:ok, :unchanged} = ReadModel.migrate(AuthorView)
    assert [%{score: 3}] = Ash.read!(AuthorView)

    {:ok, _} =
      Mongo.command(TestRepo, [collMod: "visible_authors", viewOn: "authors", pipeline: []], opts)

    assert {:error, :view_drift} = ReadModel.migrate(AuthorView)
    assert {:ok, _} = ReadModel.migrate(AuthorView, previous: [])
    assert [AuthorSummary, SummaryView] = ReadModel.rebuild!([SummaryView, AuthorSummary])
    assert [%{score: 3}] = Ash.read!(SummaryView)
    Ash.update!(a, %{score: 0})
    assert [] = Ash.read!(AuthorView)
    assert :ok = ReadModel.refresh!(AuthorSummary, mode: :merge)
    assert [_] = Ash.read!(AuthorSummary)
    assert :ok = ReadModel.refresh!(AuthorSummary)
    assert [] = Ash.read!(AuthorSummary)
    assert_raise ArgumentError, fn -> ReadModel.rebuild!([Author]) end
  end

  @tag timeout: 15000
  test "incremental projections remove rows that leave the filter", %{a: a, opts: opts} do
    task = Task.async(fn -> ReadModel.follow!(AuthorSummary, limit: 1) end)
    wait(opts, 200)
    Ash.update!(a, %{score: -2})
    assert :ok = Task.await(task)
    assert [] = Ash.read!(AuthorSummary)
    Ash.create!(Author, %{name: "b", score: 4})
    assert :ok = ReadModel.follow!(AuthorSummary, limit: 1)
    assert [%{score: 4}] = Ash.read!(AuthorSummary)
  end

  defp wait(_, 0), do: flunk("not initialized")

  defp wait(opts, n) do
    unless Mongo.find_one(TestRepo, "author_summary", %{}, opts) do
      Process.sleep(20)
      wait(opts, n - 1)
    end
  end
end
