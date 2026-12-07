defmodule StoatGateway.Telemetry.Measurements do
  def registry_count(event_name, target_registry) do
    :telemetry.execute(
      event_name,
      %{count: Registry.count(target_registry)},
      %{}
    )
  end

  def group_count(event_name, target_group) do
    :telemetry.execute(
      event_name,
      %{count: Group.local_registry_count(target_group)},
      %{}
    )
  end
end
