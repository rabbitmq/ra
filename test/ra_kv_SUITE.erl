-module(ra_kv_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-include("src/ra.hrl").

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
     live_indexes_are_read_in_growing_batches,
     live_entry_batches_shrink_after_large_entries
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

live_indexes_are_read_in_growing_batches(_Config) ->
    Kv1 = ?KV(1), Kv2 = ?KV(2), Kv3 = ?KV(3),
    Members = [{Kv1, node()}, {Kv2, node()}],
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME,
                                     #{members => Members}),
    {ok, _, KvId} = ra:members(hd(Members)),
    NumKeys = 2000,
    [{ok, #{}} = ra_kv:put(KvId, <<"key_", (integer_to_binary(I))/binary>>, I, 5000)
     || I <- lists:seq(1, NumKeys)],
    ok = ra:aux_command(KvId, take_snapshot),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{snapshot_index := SnapIdx,
                                   last_index := LastIdx}}, _} =
                       ra:member_overview(KvId),
                   SnapIdx == LastIdx
           end, 100, 100),
    {ok, #{machine := #{live_indexes := LiveIndexes}}, _} = ra:member_overview(KvId),

    Pid = whereis(element(1, KvId)),
    Session = trace:session_create(?FUNCTION_NAME, self(), []),
    KvId3 = {Kv3, node()},
    try
        MFA = {ra_server_proc, read_entries0, 3},
        1 = trace:function(Session, MFA, true, [call_time]),
        1 = trace:process(Session, Pid, true, [call]),
        ok = add_and_catch_up(KvId, KvId3),
        %% After 16, 32 and 64 entries, reads are capped at 128.
        ?assertMatch({call_time, [{Pid, 18, _, _}]}, trace:info(Session, MFA, call_time))
    after
        trace:session_destroy(Session)
    end,

    {ok, {Reads3, _}} = ra_server_proc:read_entries(KvId3, LiveIndexes,
                                                     undefined, 5000),
    ?assertEqual(NumKeys, map_size(Reads3)),
    ra:delete_cluster([KvId3 | Members]),
    ok.

live_entry_batches_shrink_after_large_entries(_Config) ->
    KvId = {?KV(1), node()},
    KvId3 = {?KV(3), node()},
    Members = [KvId, {?KV(2), node()}],
    {ok, _, _} = ra_kv:start_cluster(?SYS, ?FUNCTION_NAME, #{members => Members}),
    #{snapshot_chunk_size := Limit} = ra_system:fetch(?SYS),
    Large = binary:copy(<<1>>, Limit div 16),
    Values = lists:duplicate(112, small) ++ lists:duplicate(240, Large),
    Put = fun (I, V) ->
                  {ok, #{}} = ra_kv:put(KvId, integer_to_binary(I), V, 5000)
          end,
    [Put(I, V) || {I, V} <- lists:enumerate(Values)],
    ra_log_wal:force_roll_over(ra_log_wal),
    ra_log_wal:last_writer_seq(ra_log_wal, <<>>),
    ra_log_segment_writer:await(ra_log_segment_writer),
    %% Repeat the same size transition in the mem table.
    [Put(I, V) || {I, V} <- lists:enumerate(length(Values) + 1, Values)],
    {ok, _, Leader} = ra:members(KvId),
    ok = ra:aux_command(Leader, take_snapshot),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{snapshot_index := S, last_index := L}}, _} =
                       ra:member_overview(Leader),
                   S == L
           end, 100, 100),
    Session = trace:session_create(?FUNCTION_NAME, self(), []),
    try
        Rpc = #install_snapshot_rpc{chunk_state = {0, pre}, data = '$1', _ = '_'},
        1 = trace:function(Session, {gen_statem, call, 3},
                           [{[KvId3, Rpc, '_'], [], [{message, {length, '$1'}}]}], []),
        1 = trace:process(Session, whereis(element(1, Leader)), true,
                          [call, arity, set_on_spawn]),
        ok = add_and_catch_up(Leader, KvId3),
        Ref = trace:delivered(Session, all),
        receive {trace_delivered, all, Ref} -> ok end,
        %% Each run starts with 112 small entries, then 240 large ones.
        Run = [16, 32, 64, 128, 64, 32, 16],
        ?assertEqual(Run ++ Run, chunk_sizes([]))
    after
        trace:session_destroy(Session),
        ra:delete_cluster([KvId3 | Members])
    end.

chunk_sizes(Acc) ->
    receive
        {trace, _, call, {gen_statem, call, 3}, Count} ->
            chunk_sizes([Count | Acc])
    after 0 ->
        lists:reverse(Acc)
    end.

add_and_catch_up(KvId, KvId3) ->
    ok = ra_kv:add_member(?SYS, KvId3, KvId),
    {ok, #{log := #{last_index := Kv1LastIndex}}, _} = ra:member_overview(KvId),
    ok = ra_lib:retry(
           fun () ->
                   {ok, #{log := #{last_index := LastIdx}}, _} =
                       ra:member_overview(KvId3),
                   Kv1LastIndex == LastIdx
           end, 100, 100).
