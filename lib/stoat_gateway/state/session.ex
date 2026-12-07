defmodule Stoat.State.Ready do
  @derive Jason.Encoder

  defstruct type: "Ready",
            users: [],
            servers: [],
            channels: [],
            members: [],
            emojis: [],
            voice_states: [],
            user_settings: %{},
            channel_unreads: [],
            policy_changes: []
end

defmodule StoatGateway.Session do
  alias StoatGateway.Web.ReadyFields
  use GenServer, restart: :transient
  require OpenTelemetry.Tracer, as: Tracer
  require Logger
  # Arbitrary 20s timeout to resume
  @socket_disconnect_timeout 5_000

  defstruct id: nil,
            ready: false,
            ready_fields: %ReadyFields{},
            user_id: nil,
            data: %{},
            session: nil,
            linked_socket: nil,
            linked_presence: nil,
            type: :user,
            forwarding: true,
            servers: %{},
            channels: [],
            memberships: %{},
            users: [],
            linked_servers: %{}

  @type t :: %__MODULE__{
          id: String.t(),
          ready: boolean(),
          ready_fields: ReadyFields.t(),
          user_id: String.t(),
          data: map(),
          session: String.t(),
          linked_socket: pid(),
          linked_presence: pid(),
          type: atom(),
          forwarding: boolean(),
          servers: map(),
          channels: list(),
          memberships: map(),
          users: list(),
          linked_servers: map()
        }

  def start_link(%{
        socket: socket,
        data: %{"user_id" => id, "_id" => session} = _data,
        type: type,
        ready_fields: ready_fields,
        trace: trace
      }) do
    GenServer.start_link(
      __MODULE__,
      {%__MODULE__{
         user_id: id,
         linked_socket: socket,
         session: session,
         type: type,
         ready_fields: ready_fields
       }, trace}
    )
  end

  def start_link(%{
        socket: socket,
        data: %{
          "_id" => id
        },
        type: type,
        ready_fields: ready_fields,
        trace: trace
      }) do
    GenServer.start_link(
      __MODULE__,
      {%__MODULE__{
         user_id: id,
         linked_socket: socket,
         session: id,
         type: type,
         ready_fields: ready_fields
       }, trace}
    )
  end

  @spec lookup(binary(), binary()) :: {:ok, pid()} | {:error, atom()}
  def lookup(id, session_id) do
    case Registry.match(Stoat.Sessions, id, session_id) do
      [{session_pid, _}] ->
        {:ok, session_pid}

      _ ->
        {:error, :not_found}
    end
  end

  def init({%__MODULE__{} = state, trace}) do
    id = :crypto.strong_rand_bytes(16) |> Base.encode16()
    Logger.metadata(user_id: state.user_id, session_id: id, span_id: trace)
    Logger.info("session init type: #{state.type}")
    Tracer.set_current_span(trace)
    :telemetry.execute([:gateway, :session, :init], %{}, %{type: state.type})
    Process.monitor(state.linked_socket)
    Registry.register(Stoat.Sessions, state.user_id, id)
    # let the socket know of the PID in case we have error'd and are a new Process
    send(state.linked_socket, {:session_ack, self()})
    {:ok, %{state | id: id}, {:continue, :ready}}
  end

  def handle_continue(:ready, %__MODULE__{} = state) do
    Tracer.with_span :handle_continue_ready do
      Tracer.set_attribute("session.id", state.id)
      Tracer.set_attribute("user.id", state.user_id)
      Tracer.set_attribute("user.session", state.session)
      user = Stoat.User.fetch_by_id(state.user_id)
      state = %{state | data: user}

      memberships =
        Stoat.User.fetch_server_memberships(state.user_id)
        |> Map.new(fn %{"_id" => %{"server" => server_id}} = membership ->
          {server_id, membership}
        end)

      servers =
        Map.keys(memberships)
        |> Stoat.Server.fetch_many()
        |> Map.new(fn %{"_id" => id} = server ->
          {id, server}
        end)

      channel_ids = Map.values(servers) |> Enum.flat_map(& &1["channels"])
      user_channels = Stoat.User.fetch_user_channels(state.user_id)

      channels =
        Mongo.find(:mongo_db, "channels", %{_id: %{"$in": channel_ids}}) |> Enum.to_list()

      channels =
        Stoat.Permissions.filter_inaccessible_channels(
          channels ++ user_channels,
          servers,
          memberships,
          state.user_id
        )

      dm_channels = filter_dm_channels(channels)

      dm_recipients =
        Enum.flat_map(dm_channels, fn channel -> Map.get(channel, "recipients", []) end)
        |> Enum.filter(fn user_id -> user_id != state.user_id end)

      Tracer.add_event("channels_filtering", %{})

      user_ids =
        Map.get(state.data, "relations", [])
        |> Enum.map(fn %{"_id" => id} -> id end)
        |> Enum.concat(dm_recipients)
        |> Enum.uniq()

      self_status = Map.get(user, "status", %{})

      context = %{
        user_ids: user_ids,
        channels: channels,
        servers: servers,
        memberships: memberships,
        self_status: self_status
      }

      trace_ctx = Tracer.current_span_ctx()

      ready_payload =
        state
        |> ready_field_builders(context)
        |> then(
          &Task.Supervisor.async_stream_nolink(
            Stoat.Tasks.Supervisor,
            &1,
            fn {key, fun} ->
              Tracer.set_current_span(trace_ctx)
              {key, fun.()}
            end,
            timeout: 10_000,
            on_timeout: :kill_task,
            ordered: false
          )
        )
        |> Enum.reduce(%Stoat.State.Ready{}, fn
          {:ok, {key, value}}, acc ->
            Map.put(acc, key, value)

          other, acc ->
            Logger.error("ready loader failed: #{inspect(other)}")
            acc
        end)

      send(state.linked_socket, {:ready, ready_payload})
      GenServer.cast(self(), {:presence_init_link, dm_channels})

      {:noreply,
       %{
         state
         | ready: true,
           servers: servers,
           channels: channels,
           memberships: memberships,
           data: user
       }, {:continue, :ensure_link_servers}}
    end
  end

  def handle_continue(
        :ensure_link_servers,
        %__MODULE__{servers: servers, memberships: memberships} = state
      ) do
    Logger.debug("session continue link servers")

    Tracer.with_span :ensure_link_servers do
      server_pids =
        Task.Supervisor.async_stream_nolink(
          Stoat.Tasks.Supervisor,
          Map.keys(servers),
          fn id -> {id, StoatGateway.Server.lookup_or_start(id)} end,
          max_concurrency: 5,
          timeout: 15_000,
          on_timeout: :kill_task,
          ordered: false
        )
        |> Enum.flat_map(fn
          {:ok, {id, {:ok, pid}}} ->
            [{id, pid}]

          other ->
            Logger.warning("server link failed: #{inspect(other)}")
            []
        end)

      linked =
        Map.new(server_pids, fn {id, pid} ->
          # v2: we'll reduce DB calls and initially send server_ids as unavailable
          # as servers are started the membership process will cause ServerAvailable events to get fired
          GenServer.cast(
            pid,
            {:session_link_async, state.id, state.type, state.user_id, self(), memberships[id]}
          )

          Tracer.add_event("server_link.session_link_async", %{server_id: id})

          {id, {pid, Process.monitor(pid)}}
        end)

      {:noreply, %{state | linked_servers: linked}}
    end
  end

  def handle_cast({:presence_init_link, dm_channels}, %__MODULE__{} = state) do
    Logger.debug("session init presence link")

    Tracer.with_span :presence_init_link do
      Redix.command(:redix, ["SADD", "sessions:#{state.user_id}", state.id])
      Tracer.add_event(":presence_init_link.sessions_redis_SADD", %{})

      relationships = Map.get(state.data, "relations", [])
      self_status = Map.get(state.data, "status", %{})

      presence_pid =
        case StoatGateway.Presence.lookup(state.user_id) do
          {:ok, pid} ->
            Tracer.add_event(":presence_init_link.lookup_success", %{})
            pid

          _ ->
            {:ok, pid} =
              StoatGateway.Presence.supervised_start(
                state.user_id,
                dm_channels,
                relationships,
                self_status
              )

            Tracer.add_event(":presence_init_link.supervised_start", %{})
            pid
        end

      Process.monitor(presence_pid)
      status = Map.get(state.data, "status", %{})

      GenServer.cast(
        presence_pid,
        {:session_link_async, state.id, state.type, self(), status}
      )

      Tracer.add_event(":presence_init_link.session_link_async", %{})
      {:noreply, %{state | linked_presence: presence_pid}}
    end
  end

  def handle_cast(
        {:event_typing, event, channel_id},
        %__MODULE__{user_id: user, id: session_id} = state
      ) do
    # we can then move more state onto the server process and calculate it all there?
    # benefit would be less state everywhere and the server can probably cache all of this
    case Enum.find(state.channels, fn %{"_id" => id} -> id == channel_id end) do
      %{"server" => server_id} ->
        case Map.get(state.linked_servers, server_id) do
          {pid, _} ->
            GenServer.cast(pid, {:dispatch_typing, event, channel_id, user, session_id})

          _ ->
            nil
        end

      # NOTE: GDM typing
      _ ->
        GenServer.cast(state.linked_presence, {:dispatch_typing, event, channel_id})
    end

    {:noreply, state}
  end

  def handle_info(
        {:socket_dispatch, {:UserSettingsUpdate, body}},
        %{linked_socket: socket} = state
      )
      when is_pid(socket) do
    # NOTE: Add a tuple to list in our no null field Jason Decoder
    new_body =
      Map.update!(body, "update", fn update ->
        Map.new(update, fn {k, v} -> {k, Tuple.to_list(v)} end)
      end)

    send(socket, {:event_dispatch_raw, new_body})

    {:noreply, state}
  end

  def handle_info(
        {:socket_dispatch, {:DeleteSession, %{"session_id" => session_id} = body}},
        %__MODULE__{session: session, linked_socket: socket} = state
      )
      when session_id == session do
    send(socket, {:event_dispatch_raw, body})
    {:stop, {:shutdown, :session_logout_normal}, state}
  end

  def handle_info(
        {
          :socket_dispatch,
          {:DeleteAllSessions, body}
        },
        %__MODULE__{linked_socket: socket} = state
      ) do
    send(socket, {:event_dispatch_raw, body})
    {:stop, {:shutdown, :session_logout_normal}, state}
  end

  def handle_info(
        {
          :socket_dispatch,
          {:Logout, body}
        },
        %__MODULE__{linked_socket: socket} = state
      ) do
    send(socket, {:event_dispatch_raw, body})
    {:stop, {:shutdown, :session_logout_normal}, state}
  end

  def handle_info(
        {:socket_dispatch, {:ServerCreate, {%{"id" => server_id} = payload, pid}}},
        %__MODULE__{linked_socket: socket} = state
      )
      when is_pid(socket) do
    GenServer.cast(
      pid,
      {:session_link_async, state.id, state.type, state.user_id, self(), %{"roles" => []}}
    )

    ref = Process.monitor(pid)
    send(socket, {:event_dispatch_raw, payload})
    new_linked = Map.put(state.linked_servers, server_id, {pid, ref})
    {:noreply, %{state | linked_servers: new_linked}}
  end

  def handle_info({:socket_dispatch, {_event, body}}, %{linked_socket: socket} = state)
      when is_pid(socket) do
    send(socket, {:event_dispatch_raw, body})
    {:noreply, state}
  end

  # NOTE: SessionResume in future we'll buffer events here
  def handle_info({:socket_dispatch, _}, state), do: {:noreply, state}

  def handle_info({:presence_roundabout, payload}, %__MODULE__{} = state)
      when is_pid(state.linked_presence) do
    send(state.linked_presence, {:presence_update, payload})
    {:noreply, state}
  end

  def handle_info({:presence_roundabout, _}, state), do: {:noreply, state}

  def handle_info({:DOWN, _ref, :process, pid, _}, %__MODULE__{} = state)
      when pid == state.linked_socket do
    Logger.debug("session received :DOWN from linked socket - exiting...")

    Process.send_after(self(), :check_socket_timeout, @socket_disconnect_timeout)
    {:noreply, %{state | forwarding: false}}
  end

  def handle_info({:DOWN, _ref, :process, pid, _}, %__MODULE__{} = state)
      when pid == state.linked_presence do
    Process.send_after(self(), :presence_reconnect_attempt, 2_000)
    {:noreply, state}
  end

  def handle_info({:DOWN, _ref, :process, _pid, _}, state), do: {:noreply, state}

  def handle_info(:check_socket_timeout, %__MODULE__{} = state) do
    case Process.alive?(state.linked_socket) do
      true ->
        {:noreply, state}

      _ ->
        Logger.debug("session terminating due to socket timeout")
        {:stop, :normal, state}
    end
  end

  def handle_info(:presence_reconnect_attempt, %__MODULE__{} = state) do
    case StoatGateway.Presence.lookup(state.user_id) do
      {:ok, pid} ->
        status = Map.get(state.data, "status", %{})

        GenServer.cast(
          pid,
          {:session_link_async, state.id, state.type, self(), status}
        )

        Process.monitor(pid)

        {:noreply, %{state | linked_presence: pid}}

      _ ->
        Process.send_after(self(), :presence_reconnect_attempt, 2_000)
        {:noreply, state}
    end
  end

  defp ready_field_builders(%__MODULE__{ready_fields: fields} = state, ctx) do
    [
      {fields.users, :users,
       fn ->
         [
           build_ready_user(
             state.data,
             "User",
             StoatGateway.Presence.online_from_status(ctx.self_status),
             ctx.self_status
           )
           | build_ready_users_from_state(ctx.user_ids, state)
         ]
       end},
      {fields.servers, :servers, fn -> build_ready_servers(ctx.servers) end},
      {fields.channels, :channels, fn -> ctx.channels end},
      {fields.members, :members, fn -> Map.values(ctx.memberships) end},
      {fields.emojis, :emojis,
       fn -> Stoat.Server.find_emojis_by_many(Map.keys(ctx.memberships)) end},
      {not Enum.empty?(fields.user_settings), :user_settings,
       fn -> Stoat.User.fetch_user_settings(state.user_id, fields.user_settings) end},
      {fields.channel_unreads, :channel_unreads,
       fn -> Stoat.User.fetch_unreads(state.user_id) end},
      {fields.policy_changes && state.type == :user, :policy_changes,
       fn ->
         Stoat.User.fetch_policy_changes(
           Map.get(state.data, "last_acknowledged_policy_change", 0)
         )
       end},
      {fields.voice_states, :voice_states,
       fn -> fetch_voice_states(filter_voice_enabled_channels(ctx.channels)) end},
      {fields.notification_settings, :notification_settings,
       fn -> Stoat.User.fetch_notification_settings(state.user_id, Map.keys(ctx.servers)) end}
    ]
    |> Enum.filter(fn {enabled?, _key, _fun} -> enabled? end)
    |> Enum.map(fn {_, key, fun} -> {key, fun} end)
  end

  defp build_ready_servers(servers) do
    Enum.map(servers, fn {id, server} ->
      count = Stoat.Server.fetch_approximate_user_count(id)
      Map.put(server, "approximate_member_count", count)
    end)
  end

  @spec build_ready_users_from_state(list(), __MODULE__.t()) :: list(map())
  defp build_ready_users_from_state(user_ids, %__MODULE__{} = state) do
    users = Stoat.User.fetch_by_ids(user_ids)

    relationships =
      Map.get(state.data, "relations", [])
      |> Map.new(fn %{"_id" => id, "status" => status} -> {id, status} end)

    Enum.map(users, fn {id, user} ->
      relation_status = Map.get(relationships, id, nil)

      {online, status} =
        case user do
          %{"status" => status} ->
            {StoatGateway.Presence.online_from_status(status), status}

          %{} ->
            maybe_get_presence(id, relation_status, state)
        end

      Tracer.add_event("session.maybe_get_presence:fetch_presence_status", %{
        target_user_id: id
      })

      build_ready_user(user, relation_status, online, status)
    end)
    |> Enum.reject(&is_nil/1)
  end

  defp build_ready_user(_user, "BlockedOther", _online, _status), do: nil

  defp build_ready_user(user, relationship_status, online, status) do
    id = Map.get(user, "_id")

    %Stoat.PublicUser{
      relationship: relationship_status,
      username: Map.get(user, "username"),
      discriminator: Map.get(user, "discriminator"),
      display_name: Map.get(user, "display_name"),
      avatar: Map.get(user, "avatar", %{}),
      badges: Stoat.User.transform_badges(id, Map.get(user, "badges", 0)),
      pronouns: Map.get(user, "pronouns"),
      online: online,
      _id: id,
      status: status
    }
  end

  # Presence fetch transform based on relation:
  # https://github.com/stoatchat/stoatchat/blob/main/crates/core/database/src/util/bridge/v0.rs#L1084
  defp maybe_get_presence(_user_id, _relation, %__MODULE__{type: :bot} = _state) do
    {false, %{}}
  end

  defp maybe_get_presence(_user_id, "BlockedOther", %__MODULE__{} = _state) do
    {false, %{}}
  end

  defp maybe_get_presence(user_id, _relation, %__MODULE__{} = _state) do
    case :ets.lookup(:presences, user_id) do
      [{_, user_status}] ->
        Logger.debug(
          "session: build_ready_users -> maybe_get_presence: fetching presence for #{user_id}"
        )

        user_status

      [] ->
        {false, %{}}
    end
  end

  defp fetch_voice_states(voice_channels) do
    Enum.map(voice_channels, fn %{"_id" => id} ->
      case Redix.command(:redix, ["SMEMBERS", "vc_members:#{id}"]) do
        {:ok, []} ->
          nil

        {:ok, members} ->
          participants = fetch_voice_participants(id, members)

          %{
            id: id,
            participants: participants
          }

        {:error, _} ->
          nil
      end
    end)
    |> Enum.reject(fn state -> state == nil end)
  end

  def fetch_voice_participants(channel_id, members) do
    Enum.map(members, fn id ->
      participant_key = "#{id}:#{channel_id}"

      case Redix.command(:redix, [
             "MGET",
             "joined_at:#{participant_key}",
             "is_publishing:#{participant_key}",
             "is_receiving:#{participant_key}",
             "screensharing:#{participant_key}",
             "camera:#{participant_key}"
           ]) do
        {:ok, [joined_at, publishing, receiving, screenshare, camera]} ->
          %{
            id: id,
            joined_at: joined_at,
            is_publishing: intstring_to_bool!(publishing),
            is_receiving: intstring_to_bool!(receiving),
            screensharing: intstring_to_bool!(screenshare),
            camera: intstring_to_bool!(camera)
          }

        _ ->
          nil
      end
    end)
  end

  def intstring_to_bool!("0"), do: false
  def intstring_to_bool!("1"), do: true
  def intstring_to_bool!(_), do: false

  defp filter_dm_channels(channels) do
    Enum.filter(channels, fn %{"channel_type" => type} ->
      type in ["DirectMessage", "Group", "SavedMessages"]
    end)
  end

  defp filter_voice_enabled_channels(channels) do
    Enum.filter(channels, fn %{"channel_type" => type} = channel ->
      case type do
        "DirectMessage" ->
          true

        "Group" ->
          true

        "TextChannel" ->
          case channel do
            %{"voice" => _voice} -> true
            _ -> false
          end

        _ ->
          false
      end
    end)
  end

  # Clean-up important state
  def terminate(reason, state) do
    Tracer.add_event("session.terminate", %{reason: reason})
    Registry.unregister_match(Stoat.Sessions, state.user_id, state.id)
    Redix.command(:redix, ["SREM", "sessions:#{state.user_id}", state.id])
  end

  def code_change(_old_vsn, state, _extra), do: {:ok, state}
end
