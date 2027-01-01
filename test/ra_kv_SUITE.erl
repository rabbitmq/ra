-module(ra_kv_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include("ra.hrl").

-define(SYS, default).

%%%===================================================================
%%% Common Test callbacks
%%%===================================================================

all() ->
    [
     {group, tests}
    ].


all_tests() ->
    [
     basics,
     delete_key,
     snapshot_replication,
     snapshot_replication_interrupted,
     snapshot_replication_with_many_live_indexes,
     snapshot_written_during_snapshot_send,
     snapshot_sender_stops_on_leader_change,
     snapshot_sender_stops_when_leader_is_killed,
     snapshot_sender_survives_terminating_leader,
     snapshot_reply_during_pre_phase,
     snapshot_reply_during_chunk_phase,
     snapshot_higher_term_stops_sender,
     snapshot_read_wait_is_bounded,
     snapshot_read_response_at_deadline
    ].

groups() ->
    [
     {tests, [], all_tests()}
    ].

init_per_suite(Config) ->
    %% as we're not starting the ra application and we want the logs
    ra_env:configure_logger(logger),
    {ok, _} = ra:start_in(?config(priv_dir, Config)),
    Config.

end_per_suite(_Config) ->
    application:stop(ra),
    ok.

init_per_group(_Group, Config) ->
    Config.

end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(TestCase, Config) ->
    DataDir = filename:join(?config(priv_dir, Config), TestCase),
    [{data_dir, DataDir}, {cluster_name, TestCase} | Config].

end_per_testcase(TestCase, _Config)
  when TestCase == snapshot_written_during_snapshot_send orelse
       TestCase == snapshot_sender_stops_on_leader_change orelse
       TestCase == snapshot_sender_stops_when_leader_is_killed orelse
       TestCase == snapshot_sender_survives_terminating_leader ->
    release(write),
    release(accept),
    meck:unload(),
    persistent_term:erase({?MODULE, write}),
    persistent_term:erase({?MODULE, accept}),
    ok;
end_per_testcase(_TestCase, _Config) ->
    ok.

%%%===================================================================
%%% Test cases
%%%===================================================================

-define(KV(N),
        binary_to_atom(<<(atom_to_binary(?FUNCTION_NAME))/binary,
                         (integer_to_binary(N))/binary>>)).

delete_key(_Config) ->
    Kv1 = ?KV(1),
    Members = [{Kv1, node()}],
    KvId = hd(Members),
    {ok, Members, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                          #{members => Members}),
    %% Put some keys
    {ok, #{}} = ra_kv:put(KvId, <<"k1">>, <<"k1-value">>, 5000),
    {ok, #{}} = ra_kv:put(KvId, <<"k2">>, <<"k2-value">>, 5000),
    {ok, #{}} = ra_kv:put(KvId, <<"k3">>, <<"k3-value">>, 5000),

    %% Verify keys exist
    ?assertMatch({ok, #{machine := #{num_keys := 3}}, KvId},
                 ra:member_overview(KvId)),

    %% Delete a key
    {ok, #{}} = ra_kv:delete(KvId, <<"k2">>, 5000),

    %% Verify key count decreased
    ?assertMatch({ok, #{machine := #{num_keys := 2}}, KvId},
                 ra:member_overview(KvId)),

    %% Verify deleted key returns not_found
    ?assertMatch({error, not_found}, ra_kv:get(KvId, <<"k2">>, 5000)),

    %% Verify other keys still exist
    ?assertMatch({ok, _, <<"k1-value">>}, ra_kv:get(KvId, <<"k1">>, 5000)),
    ?assertMatch({ok, _, <<"k3-value">>}, ra_kv:get(KvId, <<"k3">>, 5000)),

    %% Deleting non-existent key returns error
    ?assertMatch({error, {not_found, _}}, ra_kv:delete(KvId, <<"k2">>, 5000)),

    %% Can re-add deleted key
    {ok, #{}} = ra_kv:put(KvId, <<"k2">>, <<"k2-new-value">>, 5000),
    ?assertMatch({ok, #{machine := #{num_keys := 3}}, KvId},
                 ra:member_overview(KvId)),
    ?assertMatch({ok, _, <<"k2-new-value">>}, ra_kv:get(KvId, <<"k2">>, 5000)),

    ra:delete_cluster([KvId]),
    ok.

snapshot_replication_interrupted(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}],
    KvId = hd(Members),
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    ra:transfer_leadership(KvId, KvId),
    Data = crypto:strong_rand_bytes(100_000),
    %% write 10k entries of different keys
    [{ok, #{}} = ra_kv:put(KvId, term_to_binary(I), Data, 5000)
     || I <- lists:seq(1, 10_000)],
    ?assertMatch({ok, #{machine := #{num_keys := 10_000}}, KvId},
                 ra:member_overview(KvId)),

    ra_log_wal:force_roll_over(ra_log_wal),
    ra_log_wal:last_writer_seq(ra_log_wal, <<>>),
    ra_log_segment_writer:await(ra_log_segment_writer),
    ok = ra:aux_command(KvId, take_snapshot),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{snapshot_index := SnapIdx,
                                   last_index := LastIdx}}, _} =
                       ra:member_overview(KvId),
                   SnapIdx == LastIdx
           end, 100, 100),
    KvId3 = {Kv3, node()},
    ok = ra_kv:add_member(?SYS, KvId3, KvId),
    KvId3Pid = whereis(Kv3),
    ?assert(is_pid(KvId3Pid)),
    %% wait for the follower to enter snapshot state
    ok = ra_lib:retry(
           fun () ->
                   receive_snapshot == element(2, hd(ets:lookup(ra_state, Kv3)))
           end, 100, 100),

    ct:pal("ra_state ~p", [ets:tab2list(ra_state)]),
    ok = ra:stop_server(?SYS, KvId3),
    [{ok, #{}} = ra_kv:put(KvId, term_to_binary(I), Data, 5000)
     || I <- lists:seq(10_001, 10_010)],
    ok = ra:restart_server(?SYS, KvId3),
    {ok, #{log := #{last_index := Kv1LastIndex  }}, _} = ra:member_overview(KvId),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{last_index := LastIdx}}, _} =
                       ra:member_overview(KvId3),
                   Kv1LastIndex == LastIdx
           end, 100, 256),
    ra:delete_cluster([KvId, {Kv2, node()}, KvId3]),
    ok.

snapshot_replication(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}],
    KvId = hd(Members),
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    ra:transfer_leadership(KvId, KvId),
    {ok, #{}} = ra_kv:put(KvId, <<"k1">>, <<"k1-value01">>, 5000),
    %% write 10k entries with different keys
    [{ok, #{}} = ra_kv:put(KvId, integer_to_binary(I), I, 5000)
     || I <- lists:seq(1, 5000)],

    ?assertMatch({ok, #{machine := #{num_keys := _}}, KvId},
                 ra:member_overview(KvId)),
    ra_log_wal:force_roll_over(ra_log_wal),
    %% wait for rollover processing
    ra_log_wal:last_writer_seq(ra_log_wal, <<>>),
    %% wait for segment writer to process
    ra_log_segment_writer:await(ra_log_segment_writer),
    %% promt ra_kv to take a snapshot
    ok = ra:aux_command(KvId, take_snapshot),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{snapshot_index := SnapIdx,
                                   last_index := LastIdx}}, _} =
                       ra:member_overview(KvId),
                   SnapIdx == LastIdx
           end, 100, 100),

    KvId3 = {Kv3, node()},
    ok = ra_kv:add_member(?SYS, KvId3, KvId),
    KvId3Pid = whereis(Kv3),
    ?assert(is_pid(KvId3Pid)),
    {ok, #{}} = ra_kv:put(KvId, <<"k3">>, <<"k3-value">>, 5000),
    {ok, #{}} = ra_kv:put(KvId, <<"k4">>, <<"k4-value">>, 5000),
    ok = ra:aux_command(KvId, take_snapshot),
    % timer:sleep(1000),
    {ok, #{log := #{last_index := Kv1LastIndex  }}, _} = ra:member_overview(KvId),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{last_index := LastIdx}}, _} =
                       ra:member_overview(KvId3),
                   Kv1LastIndex == LastIdx
           end, 100, 100),
    ct:pal("counters ~p", [ra_counters:counters(KvId3, [last_applied])]),
    %% ensure Kv3 did not crash during snapshot replication
    ?assertEqual(KvId3Pid, whereis(Kv3)),

    ok = ra:stop_server(default, KvId3),

    {ok, #{}} = ra_kv:put(KvId, <<"k5">>, <<"k5-value">>, 5000),
    {ok, #{}} = ra_kv:put(KvId, <<"k6">>, <<"k6-value">>, 5000),
    ok = ra:aux_command(KvId, take_snapshot),

    ok = ra:restart_server(default, KvId3),
    {ok, #{log := #{last_index := Kv1LastIndex2}}, _} = ra:member_overview(KvId),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{last_index := LastIdx}}, _} =
                       ra:member_overview(KvId3),
                   Kv1LastIndex2 == LastIdx
           end, 100, 100),

    ra:delete_cluster([KvId, {kv2, node()}, KvId3]),
    ok.

basics(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), _Kv3 = ?KV(3),
    Members = [{Kv1, node()}],
    KvId = hd(Members),
    {ok, Members, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                          #{members => Members}),
    {ok, #{}} = ra_kv:put(KvId, <<"k1">>, <<"k1-value01">>, 5000),
    K2 = <<"k2">>,
    %% write 10k entries of the same key
    [{ok, #{}} = ra_kv:put(KvId, K2, I, 5000)
     || I <- lists:seq(1, 10000)],

    ct:pal("kv get ~p", [ra_kv:get(KvId, <<"k1">>, 5000)]),
    ct:pal("leaderboard ~p", [ets:tab2list(ra_leaderboard)]),

    ?assertMatch({ok, #{machine := #{num_keys := 2}}, KvId},
                 ra:member_overview(KvId)),
    ra_log_wal:force_roll_over(ra_log_wal),
    %% wait for rollover processing
    ra_log_wal:last_writer_seq(ra_log_wal, <<>>),
    %% wait for segment writer to process
    ra_log_segment_writer:await(ra_log_segment_writer),
    %% promt ra_kv to take a snapshot
    ok = ra:aux_command(KvId, take_snapshot),
    %% wait for snapshot to complete
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{snapshot_index := SnapIdx,
                                   num_segments := NumSegments,
                                   last_index := LastIdx}}, _} =
                       ra:member_overview(KvId),
                   SnapIdx == LastIdx andalso NumSegments == 2
           end, 100, 100),
    %% restart server to test recovery
    ok = ra:stop_server(default, KvId),
    ok = ra:restart_server(default, KvId),
    {ok, #{index := LastIdx}} = ra_kv:put(KvId, <<"k3">>, <<"k3">>, 5000),
    {ok, #{machine := #{live_indexes := Live},
           log := #{range := {_, KvIdLastIdx}}}, _} = ra:member_overview(KvId),
    {ok, {Reads, _}} = ra_server_proc:read_entries(KvId, [LastIdx | Live],
                                                   undefined, 1000),
    ?assertEqual(3, map_size(Reads)),
    % ct:pal("ReadRes ~p", [Reads]),
    KvId2 = {Kv2, node()},
    ok = ra_kv:add_member(?SYS, KvId2, KvId),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{range := {_, Last}}}, _} =
                       ra:member_overview(KvId2),
                   Last >= KvIdLastIdx
           end, 100, 100),
    {ok, {Reads2, _}} = ra_server_proc:read_entries(KvId2, [LastIdx | Live],
                                                    undefined, 1000),
    ?assertEqual(3, map_size(Reads2)),
    ra_log_wal:force_roll_over(ra_log_wal),
    ra_log_wal:last_writer_seq(ra_log_wal, <<>>),
    ra_log_segment_writer:await(ra_log_segment_writer),
    {ok, {Reads3, _}} = ra_server_proc:read_entries(KvId2, [LastIdx | Live],
                                                    undefined, 1000),
    ?assertEqual(3, map_size(Reads3)),

    %% TODO: test recovery of kv
    ok = ra:stop_server(default, KvId2),
    ok = ra:restart_server(default, KvId2),
    {ok, {Reads4, _}} = ra_server_proc:read_entries(KvId2, [LastIdx | Live],
                                                    undefined, 1000),

    ?assertEqual(3, map_size(Reads4)),
    ra:trigger_compaction(KvId),
    %% wait for compaction by querying counters
    ok = ra_lib:retry(
           fun () ->
                   #{major_compactions := Maj} =
                       ra_counters:counters(KvId, [major_compactions]),
                   Maj == 1
           end, 10, 100),
    {ok, {Reads5, _}} = ra_server_proc:read_entries(KvId, [LastIdx | Live],
                                                    undefined, 1000),
    ?assertEqual(Reads4, Reads5),
    ct:pal("counters ~p", [ra_counters:overview(KvId)]),
    ok = ra_kv:remove_member(?SYS, KvId2, KvId),
    ct:pal("members ~p", [ra:members(KvId)]),
    ra:delete_cluster([KvId]),
    ok.

%% Test that exercises the pipelined async read path during snapshot sending.
%% This requires more than 16 unique keys (live indexes) to trigger multiple
%% read chunks in send_pre_snapshot_entries.
snapshot_replication_with_many_live_indexes(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}],
    KvId = hd(Members),
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    ra:transfer_leadership(KvId, KvId),

    %% Write 50 unique keys to create 50 live indexes.
    %% This will require 4 chunks (50 / 16 = 3.125, rounded up to 4)
    %% which exercises the pipelining code path.
    NumKeys = 50,
    [begin
         Key = <<"key_", (integer_to_binary(I))/binary>>,
         {ok, #{}} = ra_kv:put(KvId, Key, I, 5000)
     end || I <- lists:seq(1, NumKeys)],

    ?assertMatch({ok, #{machine := #{num_keys := NumKeys}}, KvId},
                 ra:member_overview(KvId)),

    %% Force WAL rollover and wait for segments
    ra_log_wal:force_roll_over(ra_log_wal),
    ra_log_wal:last_writer_seq(ra_log_wal, <<>>),
    ra_log_segment_writer:await(ra_log_segment_writer),

    %% Take a snapshot - this will include all 50 live indexes
    ok = ra:aux_command(KvId, take_snapshot),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{snapshot_index := SnapIdx,
                                   last_index := LastIdx}}, _} =
                       ra:member_overview(KvId),
                   SnapIdx == LastIdx
           end, 100, 100),

    %% Verify we have the expected number of live indexes
    {ok, #{machine := #{live_indexes := LiveIndexes}}, _} = ra:member_overview(KvId),
    ?assertEqual(NumKeys, length(LiveIndexes)),

    %% Add a new member - this triggers snapshot replication
    %% The leader will send the snapshot with all 50 live indexes,
    %% which will be chunked into 4 batches of 16, 16, 16, 2 entries.
    %% This exercises the pipelined async read path in send_pre_snapshot_entries.
    KvId3 = {Kv3, node()},
    ok = ra_kv:add_member(?SYS, KvId3, KvId),
    KvId3Pid = whereis(Kv3),
    ?assert(is_pid(KvId3Pid)),

    %% Wait for the new member to catch up
    {ok, #{log := #{last_index := Kv1LastIndex}}, _} = ra:member_overview(KvId),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{last_index := LastIdx}}, _} =
                       ra:member_overview(KvId3),
                   Kv1LastIndex == LastIdx
           end, 100, 100),

    %% Verify the new member received all the live indexes
    {ok, {Reads, _}} = ra_server_proc:read_entries(KvId3, LiveIndexes,
                                                    undefined, 5000),
    ?assertEqual(NumKeys, map_size(Reads)),

    %% Verify the new member didn't crash during snapshot replication
    ?assertEqual(KvId3Pid, whereis(Kv3)),

    ra:delete_cluster([KvId, {Kv2, node()}, KvId3]),
    ok.

%% A snapshot whose write started before a snapshot sender was scheduled
%% must become current before the sender reads its live entries.
%%
%% The machine asks for snapshots with [{written, Idx}, no_snapshot_sends],
%% as rabbit_fifo does. meck holds two calls so that the order is the same
%% every run: the write of the second snapshot, and the follower's
%% begin_accept of the snapshot sent after that write.
snapshot_written_during_snapshot_send(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}, {Kv3, node()}],
    [KvId, _, KvId3] = Members,
    meck:new(ra_kv, [passthrough]),
    meck:expect(ra_kv, handle_aux,
                fun (RaState, Type, take_snapshot, Aux0, Int0) ->
                        {reply, ok, Aux, Int,
                         [{release_cursor, Idx, Mac, #{condition := Cs}}]} =
                            meck:passthrough([RaState, Type, take_snapshot,
                                              Aux0, Int0]),
                        {reply, ok, Aux, Int,
                         [{release_cursor, Idx, Mac,
                           #{condition => Cs ++ [no_snapshot_sends]}}]};
                    (RaState, Type, Cmd, Aux, Int) ->
                        meck:passthrough([RaState, Type, Cmd, Aux, Int])
                end),
    meck:new(ra_log_snapshot, [passthrough]),
    meck:expect(ra_log_snapshot, write,
                fun (Dir, Meta, Ref, Sync) ->
                        gate(write, Meta),
                        meck:passthrough([Dir, Meta, Ref, Sync])
                end),
    meck:expect(ra_log_snapshot, begin_accept,
                fun (Dir, Meta) ->
                        gate(accept, Meta),
                        meck:passthrough([Dir, Meta])
                end),
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    ra:transfer_leadership(KvId, KvId),
    ok = ra_lib:retry(fun () -> {ok, _, KvId} = ra:members(KvId), true end,
                      100, 50),
    ok = ra:stop_server(?SYS, KvId3),

    %% S1: 64 keys, 64 live indexes
    [{ok, _} = ra_kv:put(KvId, integer_to_binary(I), I, 5000)
     || I <- lists:seq(1, 64)],
    S1 = take_snapshot_and_wait(KvId),
    %% the 32 oldest keys are deleted: their entries are not live in S2
    [{ok, _} = ra_kv:delete(KvId, integer_to_binary(I), 5000)
     || I <- lists:seq(1, 32)],

    %% S2 is taken, its write is held: S2 is pending, S1 is current
    hold(write),
    ok = ra_kv:take_snapshot(KvId),
    S2 = receive {blocked, write, #{index := WriteIdx}} -> WriteIdx
         after 10000 -> ct:fail(snapshot_write_not_started)
         end,
    ?assertEqual(S1, snapshot_index(KvId)),

    %% The follower comes back while S2 is still being written.
    hold(accept),
    ok = ra:restart_server(?SYS, KvId3),
    ok = ra_lib:retry(
           fun () ->
                   case ra:member_overview(KvId) of
                       {ok, #{cluster := #{KvId3 :=
                                  #{status := {snapshot_backoff, 0},
                                    snapshot_waiting_for_write := true}}}, _} ->
                           true;
                       _ ->
                           false
                   end
           end, 100, 50),
    PutResult = ra_kv:put(KvId, <<"during-write">>, 1, 5000),
    ?assertEqual(0, maps:get(snapshots_sent,
                             ra_counters:counters(KvId, [snapshots_sent]))),
    release(write),
    ?assertMatch({ok, _}, PutResult),
    ok = ra_lib:retry(fun () -> snapshot_index(KvId) == S2 end, 100, 50),
    receive {blocked, accept, #{index := AcceptIdx}} ->
                ?assertEqual(S2, AcceptIdx)
    after 30000 -> ct:fail(snapshot_sender_not_started)
    end,
    release(accept),
    %% wait until the follower has caught up with the leader
    {ok, _} = ra_kv:put(KvId, <<"last">>, 0, 5000),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{last_index := L}}, _} =
                       ra:member_overview(KvId),
                   {ok, #{log := #{last_index := F}}, _} =
                       ra:member_overview(KvId3),
                   L == F
           end, 900, 100),
    %% one send was enough. On main the first send crashes with
    %% {badkey, _} and the leader sends S2 after a backoff.
    ?assertMatch(#{snapshots_sent := 1},
                 ra_counters:counters(KvId, [snapshots_sent])),
    ra:delete_cluster(Members),
    ok.

snapshot_sender_stops_on_leader_change(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}, {Kv3, node()}],
    [KvId, KvId2, KvId3] = Members,
    meck:new(ra_log_snapshot, [passthrough]),
    meck:expect(ra_log_snapshot, begin_accept,
                fun (Dir, Meta) ->
                        gate(accept, Meta),
                        meck:passthrough([Dir, Meta])
                end),
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    ra:transfer_leadership(KvId, KvId),
    ok = ra_lib:retry(fun () -> {ok, _, KvId} = ra:members(KvId), true end,
                      100, 50),
    ok = ra:stop_server(?SYS, KvId3),
    [{ok, _} = ra_kv:put(KvId, integer_to_binary(I), I, 5000)
     || I <- lists:seq(1, 64)],
    _ = take_snapshot_and_wait(KvId),
    hold(accept),
    ok = ra:restart_server(?SYS, KvId3),
    receive {blocked, accept, _} -> ok
    after 30000 -> ct:fail(snapshot_sender_not_started)
    end,
    {ok, #{cluster := #{KvId3 :=
                         #{status := {sending_snapshot, Sender, _}}}}, _} =
        ra:member_overview(KvId),
    ra:transfer_leadership(KvId, KvId2),
    ok = ra_lib:retry(fun () -> {ok, _, KvId2} = ra:members(KvId2), true end,
                      100, 50),
    ok = ra_lib:retry(fun () -> not is_process_alive(Sender) end, 100, 50),
    release(accept),
    ra:delete_cluster(Members),
    ok.

snapshot_sender_stops_when_leader_is_killed(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}, {Kv3, node()}],
    [KvId, _, KvId3] = Members,
    meck:new(ra_log_snapshot, [passthrough]),
    meck:expect(ra_log_snapshot, begin_accept,
                fun (Dir, Meta) ->
                        gate(accept, Meta),
                        meck:passthrough([Dir, Meta])
                end),
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    ra:transfer_leadership(KvId, KvId),
    ok = ra_lib:retry(fun () -> {ok, _, KvId} = ra:members(KvId), true end,
                      100, 50),
    ok = ra:stop_server(?SYS, KvId3),
    [{ok, _} = ra_kv:put(KvId, integer_to_binary(I), I, 5000)
     || I <- lists:seq(1, 64)],
    _ = take_snapshot_and_wait(KvId),
    hold(accept),
    ok = ra:restart_server(?SYS, KvId3),
    receive {blocked, accept, _} -> ok
    after 30000 -> ct:fail(snapshot_sender_not_started)
    end,
    {ok, #{cluster := #{KvId3 :=
                         #{status := {sending_snapshot, Sender, _}}}}, _} =
        ra:member_overview(KvId),
    Leader = whereis(Kv1),
    exit(Leader, kill),
    ok = ra_lib:retry(fun () -> not is_process_alive(Leader) end, 100, 50),
    ok = ra_lib:retry(fun () -> not is_process_alive(Sender) end, 100, 50),
    release(accept),
    ra:delete_cluster(Members),
    ok.

snapshot_sender_survives_terminating_leader(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}, {Kv3, node()}],
    [KvId, _, KvId3] = Members,
    meck:new(ra_log_snapshot, [passthrough]),
    meck:expect(ra_log_snapshot, begin_accept,
                fun (Dir, Meta) ->
                        gate(accept, Meta),
                        meck:passthrough([Dir, Meta])
                end),
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    ra:transfer_leadership(KvId, KvId),
    ok = ra_lib:retry(fun () -> {ok, _, KvId} = ra:members(KvId), true end,
                      100, 50),
    ok = ra:stop_server(?SYS, KvId3),
    [{ok, _} = ra_kv:put(KvId, integer_to_binary(I), I, 5000)
     || I <- lists:seq(1, 64)],
    _ = take_snapshot_and_wait(KvId),
    hold(accept),
    ok = ra:restart_server(?SYS, KvId3),
    receive {blocked, accept, _} -> ok
    after 30000 -> ct:fail(snapshot_sender_not_started)
    end,
    {ok, #{cluster := #{KvId3 :=
                         #{status := {sending_snapshot, Sender, _}}}}, _} =
        ra:member_overview(KvId),
    {ok, KvId} = ra:delete_cluster(Members, 5000),
    ok = ra_lib:retry(
           fun () ->
                   case ets:lookup(ra_state, Kv1) of
                       [{Kv1, terminating_leader, _}] -> true;
                       _ -> false
                   end
           end, 100, 50),
    ?assert(is_process_alive(Sender)),
    release(accept),
    ok = ra_lib:retry(fun () -> not is_process_alive(Sender) end, 100, 50),
    ok.

snapshot_reply_during_pre_phase(_Config) ->
    Reply = #append_entries_reply{term = 5, success = false,
                                  last_index = 9, next_index = 10},
    To = snapshot_reply_receiver(Reply),
    RPC = #install_snapshot_rpc{term = 5, leader_id = self(),
                                meta = #{index => 10}},
    try
        ?assertException(exit, {shutdown, snapshot_receiver_left},
                         ra_server_proc:send_pre_snapshot_entries0(
                           self(), To, RPC, [], [{1, 1, test}],
                           1000, 30000, undefined)),
        receive {'$gen_cast', {To, Reply}} -> ok
        after 1000 -> ct:fail(snapshot_reply_not_forwarded)
        end
    after
        exit(To, kill)
    end.

snapshot_reply_during_chunk_phase(_Config) ->
    Reply = #append_entries_reply{term = 5, success = false,
                                  last_index = 10, next_index = 11},
    To = snapshot_reply_receiver(Reply),
    RPC = #install_snapshot_rpc{term = 5, leader_id = self(),
                                meta = #{index => 10}},
    try
        meck:new(ra_snapshot, [passthrough]),
        meck:expect(ra_snapshot, read_chunk,
                    fun (_, _, _) -> {ok, <<"chunk">>, last} end),
        ?assertException(exit, normal,
                         ra_server_proc:send_snapshot_chunks(
                           RPC, To, undefined, 1, 1024, 1000, undefined)),
        receive {'$gen_cast', {To, Reply}} -> ok
        after 1000 -> ct:fail(snapshot_reply_not_forwarded)
        end
    after
        exit(To, kill),
        meck:unload(ra_snapshot)
    end.

snapshot_higher_term_stops_sender(_Config) ->
    Reply = #install_snapshot_result{term = 6, last_index = 10,
                                     last_term = 5},
    To = snapshot_reply_receiver(Reply),
    RPC = #install_snapshot_rpc{term = 5, leader_id = self(),
                                meta = #{index => 10}},
    try
        ?assertException(exit, normal,
                         ra_server_proc:send_pre_snapshot_entries0(
                           self(), To, RPC, [], [{1, 1, test}],
                           1000, 30000, undefined)),
        receive {'$gen_cast', {To, Reply}} -> ok
        after 1000 -> ct:fail(snapshot_reply_not_forwarded)
        end
    after
        exit(To, kill)
    end.

snapshot_read_wait_is_bounded(_Config) ->
    Test = self(),
    Leader = spawn(fun () ->
                           receive {'$gen_call', _, _} ->
                                       receive stop -> ok end
                           end
                   end),
    To = spawn(fun ReplyLoop() ->
                       receive {'$gen_call', From, Request} ->
                                   Test ! {keepalive, Request},
                                   gen_statem:reply(From,
                                                    #install_snapshot_result{}),
                                   ReplyLoop()
                       end
               end),
    try
        ReqId = gen_statem:send_request(Leader, read_entries),
        RPC = #install_snapshot_rpc{leader_id = Test},
        Deadline = erlang:monotonic_time(millisecond) + 100,
        {Micros, _} = timer:tc(
                        fun () ->
                                ?assertException(error, read_entries_timeout,
                                                 ra_server_proc:await_snapshot_read(
                                                   ReqId, Test, To, RPC,
                                                   Deadline, 1000, 20))
                        end),
        ?assert(Micros < 500000),
        receive {keepalive, #install_snapshot_rpc{chunk_state = {0, pre},
                                                  data = []}} -> ok
        after 1000 -> ct:fail(snapshot_keepalive_not_sent)
        end
    after
        exit(Leader, kill),
        exit(To, kill)
    end.

snapshot_read_response_at_deadline(_Config) ->
    Test = self(),
    Leader = spawn(fun () ->
                           receive {'$gen_call', From, _} ->
                                       gen_statem:reply(From, {ok, read_plan}),
                                       Test ! replied
                           end
                   end),
    ReqId = gen_statem:send_request(Leader, read_entries),
    receive replied -> ok
    after 1000 -> ct:fail(read_response_not_sent)
    end,
    Deadline = erlang:monotonic_time(millisecond) - 1,
    ?assertEqual(read_plan,
                 ra_server_proc:await_snapshot_read(
                   ReqId, Test, Test, #install_snapshot_rpc{},
                   Deadline, 1000, 20)),
    ok.

snapshot_reply_receiver(Reply) ->
    spawn(fun () ->
                  receive {'$gen_call', From, _} ->
                              gen_statem:reply(From, Reply),
                              receive stop -> ok end
                  end
          end).

hold(Gate) ->
    persistent_term:put({?MODULE, Gate}, self()).

release(Gate) ->
    persistent_term:put({?MODULE, Gate}, open).

gate(Gate, Meta) ->
    case persistent_term:get({?MODULE, Gate}, open) of
        open ->
            ok;
        Pid ->
            Pid ! {blocked, Gate, Meta},
            ok = ra_lib:retry(fun () ->
                                      persistent_term:get({?MODULE, Gate}, open)
                                          == open
                              end, 10000, 5)
    end.

take_snapshot_and_wait(KvId) ->
    ok = ra_kv:take_snapshot(KvId),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{snapshot_index := SnapIdx,
                                   last_index := LastIdx}}, _} =
                       ra:member_overview(KvId),
                   SnapIdx == LastIdx
           end, 100, 100),
    snapshot_index(KvId).

snapshot_index(KvId) ->
    {ok, #{log := #{snapshot_index := SnapIdx}}, _} = ra:member_overview(KvId),
    SnapIdx.
