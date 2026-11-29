defmodule StoatGateway.MixProject do
  use Mix.Project

  def project do
    [
      app: :stoat_gateway,
      version: "0.1.0",
      elixir: "~> 1.19",
      start_permanent: Mix.env() == :prod,
      releases: [
        stoat_gateway: [
          applications: [opentelemetry: :temporary, opentelemetry_exporter: :permanent]
        ]
      ],
      deps: deps()
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger, :observer, :wx],
      mod: {StoatGateway, []}
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:bandit, "~> 1.15"},
      {:websock_adapter, "~> 0.7.2"},
      {:broadway_rabbitmq, "~> 0.8.2"},
      {:nimble_options, "~> 1.1.0", override: true},
      {:jason, "~> 1.4"},
      {:msgpack, "~> 0.8.1"},
      {:mongodb_driver, "~> 1.6"},
      {:redix, "~>1.10"},
      {:ex_hash_ring, "~> 7.0"},
      {:libcluster, "~> 3.5"},
      {:toml, "~> 0.7"},
      {:telemetry, "~> 1.4"},
      {:telemetry_metrics, "~> 1.1"},
      {:telemetry_poller, "~> 0.4"},
      {:peep, "~> 5.0"},
      {:needle_ulid, git: "https://github.com/bonfire-networks/needle_ulid", ref: "c48e90b"},
      {:opentelemetry, "~> 1.7"},
      {:opentelemetry_api, "~> 1.5"},
      {:opentelemetry_exporter, "~> 1.11"},
      {:observer_cli, "2.0.0"}
    ]
  end
end
