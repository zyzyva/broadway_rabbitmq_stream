defmodule BroadwayRabbitMQStream.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/zyzyva/broadway_rabbitmq_stream"

  def project do
    [
      app: :broadway_rabbitmq_stream,
      version: @version,
      elixir: "~> 1.18",
      elixirc_paths: elixirc_paths(Mix.env()),
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      package: package(),
      docs: docs(),
      description: "A Broadway producer for RabbitMQ Streams using the native stream protocol",
      dialyzer: [
        plt_add_apps: [:ex_unit, :mix],
        plt_file: {:no_warn, "priv/plts/dialyzer.plt"}
      ]
    ]
  end

  def application do
    [
      extra_applications: [:logger]
    ]
  end

  defp elixirc_paths(:test), do: ["lib", "test/support"]
  defp elixirc_paths(_), do: ["lib"]

  defp deps do
    [
      {:broadway, "~> 1.0"},
      {:rabbitmq_stream, "~> 0.4"},
      {:ex_doc, "~> 0.34", only: :dev, runtime: false},
      {:dialyxir, "~> 1.3", only: [:dev, :test], runtime: false}
    ]
  end

  defp package do
    [
      licenses: ["MIT"],
      links: %{"GitHub" => @source_url},
      maintainers: ["Joshua Hunter"]
    ]
  end

  defp docs do
    [
      main: "BroadwayRabbitMQStream.Producer",
      source_url: @source_url
    ]
  end
end
