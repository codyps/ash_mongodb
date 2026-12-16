# Run the published quickstart in its own VM with its own sandbox.
guide = File.read!("guides/getting-started.md")
[_, script] = Regex.run(~r/```elixir\n(.*?)```/s, guide)
Code.eval_string(script, [], file: "guides/getting-started.md")
