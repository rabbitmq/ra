%% This Source Code Form is subject to the terms of the Mozilla Public
%%
%% Copyright (c) 2017-2025 Broadcom. All Rights Reserved. The term Broadcom refers to Broadcom Inc. and/or its subsidiaries.
%%
-module(ra_server_SUITE).

-compile(nowarn_export_all).
-compile(export_all).
-dialyzer({nowarn_function, [follower_handles_append_entries_rpc/1, leader_consistent_query_delay/1, leader_consistent_query/1]}).

-include("src/ra.hrl").
-include("src/ra_server.hrl").
-include_lib("eunit/include/eunit.hrl").

%% TODO: make so this is not needed
-dialyzer({nowarn_function,
           [init_test/1,
            higher_term_detected/1,
            follower_aer_term_mismatch_snapshot/1,
            follower_aer_term_mismatch_at_snapshot/1,
            setup_log/0]}).

all() ->
    [
     init_test,
     recover_restores_cluster_changes,
     recovered_cluster_change_overwritten,
     election_timeout,
     follower_aer_diverged,
     follower_aer_term_mismatch,
     follower_aer_term_mismatch_then_snapshot,
     follower_aer_term_mismatch_at_snapshot,
     follower_aer_term_mismatch_snapshot,
     follower_handles_append_entries_rpc,
     candidate_handles_append_entries_rpc,
     append_entries_reply_success_promotes_nonvoter,
     follower_aer_dupe,
     follower_leader_change_before_written,
     append_entries_reply_success,
     append_entries_reply_success_even_quorum,
     append_entries_reply_success_even_quorum_6,
     append_entries_reply_success_even_quorum_non_voter,
     append_entries_reply_success_even_quorum_new_leader,
     append_entries_reply_success_even_quorum_removed_leader,
     append_entries_reply_success_even_quorum_uncommitted_cluster_change,
     append_entries_reply_success_even_quorum_commit_index_does_not_regress,
     append_entries_reply_no_success,
     append_entries_reply_no_success_from_unknown_peer,
     follower_request_vote,
     follower_pre_vote,
     pre_vote_does_not_set_voted_for,
     pre_vote_receives_pre_vote,
     await_condition_receives_pre_vote,
     request_vote_rpc_with_lower_term,
     leader_does_not_abdicate_to_unknown_peer,
     higher_term_detected,
     pre_vote_election,
     pre_vote_election_non_voter,
     pre_vote_election_reverts,
     candidate_receives_pre_vote,
     leader_receives_pre_vote,
     leader_pre_vote_sends_snapshot_to_backoff_peer,
     candidate_election,
     is_new,
     command,
     command_notify,
     leader_enters_from_await_condition,
     follower_state_resets_peer_status,
     leader_noop_operation_enables_cluster_change,
     leader_noop_increments_machine_version,
     follower_machine_version,
     follower_install_snapshot_machine_version,
     recovery_checkpoint_reinitialises_aux_state,
     recovery_checkpoint_reinitialises_aux_state_same_version,
     leader_server_join,
     leader_noop_does_not_permit_cluster_change_in_flight,
     leader_server_join_nonvoter,
     leader_server_leave,
     leader_is_removed,
     leader_server_leave_unblocks_machine_upgrade,
     leader_server_leave_does_not_upgrade_if_other_peer_still_lagging,
     leader_server_join_does_not_upgrade_for_new_unknown_version_peer,
     follower_cluster_change,
     follower_cluster_change_overwrite,
     leader_applies_new_cluster,
     leader_applies_new_cluster_nonvoter,
     leader_appends_cluster_change_then_steps_before_applying_it,
     follower_cluster_change_overwrite_updates_membership,
     leader_receives_install_snapshot_rpc,
     follower_installs_snapshot,
     follower_installs_snapshot_with_pre,
     follower_aborts_snapshot_with_pre,
     follower_restarts_snapshot_during_pre_phase,
     follower_ignores_installs_snapshot_with_higher_machine_version,
     follower_receives_stale_snapshot,
     follower_receives_snapshot_lower_than_last_applied,
     receive_snapshot_timeout,
     receive_snapshot_new_leader_aer,
     receive_snapshot_request_vote_higher_term,
     receive_snapshot_request_vote_lower_term,
     receive_snapshot_pre_vote,
     receive_snapshot_catchall_drops_unknown,
     snapshotted_follower_received_append_entries,
     leader_received_append_entries_reply_with_stale_last_index,
     leader_receives_install_snapshot_result,
     leader_received_install_snapshot_result_and_promotes_voter,
     leader_received_append_entries_reply_and_promotes_voter,
     leader_replies_to_append_entries_rpc_with_lower_term,
     follower_aer_1,
     follower_aer_2,
     follower_aer_3,
     follower_aer_4,
     follower_aer_5,
     follower_aer_6,
     follower_aer_7,
     follower_catchup_condition,
     wal_down_condition_follower,
     wal_down_condition_leader,
     wal_down_condition_leader_commands,
     transfer_leadership,
     update_release_cursor,
     update_release_cursor_with_written_condition,
     update_release_cursor_with_no_snapshot_sends_condition,
     snapshot_cursor_waits_for_replication,
     snapshot_cursor_after_install,
     snapshot_cursor_released_when_peer_disappears,
     snapshot_cursor_holds_suspended_peer,
     snapshot_cursor_already_installed,
     snapshot_cursor_released_by_failed_aer,

     follower_heartbeat,
     follower_heartbeat_reply,
     candidate_heartbeat,
     candidate_heartbeat_reply,
     candidate_install_snapshot_rpc,
     pre_vote_heartbeat,
     pre_vote_heartbeat_reply,

     leader_heartbeat,
     leader_heartbeat_reply_same_term,
     leader_heartbeat_reply_node_size_5,
     leader_heartbeat_reply_lower_term,
     leader_heartbeat_reply_higher_term,
     leader_consistent_query_delay,
     leader_consistent_query,
     await_condition_heartbeat_dropped,
     await_condition_heartbeat_reply_dropped,
     receive_snapshot_heartbeat_dropped,
     receive_snapshot_heartbeat_reply_dropped,

     handle_down,
     persist_last_applied_with_unwritten,

     snapshot_sender_exponential_backoff,
     snapshot_sender_up_to_date_finishes_without_retry,
     snapshot_sender_up_to_date_holds_future_cursor,
     snapshot_backoff_prevents_immediate_retry,
     snapshot_backoff_skips_unneeded_snapshot,
     snapshot_waiting_for_write_resumes_on_completion,
     snapshot_backoff_reset_on_nodeup,
     snapshot_sender_down_triggers_pending_release_cursor
    ].

-define(MACFUN, fun (E, _) -> E end).
-define(N1, {n1, node()}).
-define(N2, {n2, node()}).
-define(N3, {n3, node()}).
-define(N4, {n4, node()}).
-define(N5, {n5, node()}).

groups() ->
    [ {tests, [], all()} ].

init_per_suite(Config) ->
    ok = logger:set_primary_config(level, all),
    Config.

end_per_suite(Config) ->
    Config.

init_per_testcase(TestCase, Config) ->
    ok = logger:set_primary_config(level, all),
    ok = setup_log(),
    [{test_case, TestCase} | Config].

end_per_testcase(_TestCase, Config) ->
    meck:unload(),
    Config.

id(X) -> X.

ra_server_init(Conf) ->
    ra_server:recover(ra_server:init(Conf)).

setup_log() ->
    ok = meck:new(ra_log, []),
    ok = meck:new(ra_snapshot, [passthrough]),
    ok = meck:new(ra_machine, [passthrough]),
    meck:expect(ra_log, init, fun ra_log_memory:init/1),
    meck:expect(ra_log, recover_snapshot, fun ra_log_memory:recover_snapshot/1),
    meck:expect(ra_log_meta, store, fun (_, U, K, V) ->
                                            put({U, K}, V), ok
                                    end),
    meck:expect(ra_log_meta, store_sync, fun (_, U, K, V) ->
                                                 put({U, K}, V), ok
                                         end),
    meck:expect(ra_log_meta, fetch, fun(_, U, K) ->
                                            get({U, K})
                                    end),
    meck:expect(ra_log_meta, fetch, fun (_, U, K, D) ->
                                            ra_lib:default(get({U, K}), D)
                                    end),
    meck:expect(ra_snapshot, begin_accept,
                fun(Meta, undefined) ->
                        {ok, {Meta, undefined}}
                end),
    meck:expect(ra_snapshot, accept_chunk,
                fun(Data, _OutOf, {Meta, _}) ->
                        {ok, {Meta, Data}, []}
                end),
    meck:expect(ra_snapshot, complete_accept,
                fun(Data, _Num, _Machine, {_Meta, MacSt} = State) ->
                        {State, Data ++ MacSt, [], []}
                end),
    meck:expect(ra_snapshot, abort_accept, fun(_SS) -> undefined end),
    meck:expect(ra_snapshot, accepting, fun({Meta, _}) ->
                                               {maps:get(index, Meta),
                                                maps:get(term, Meta)};
                                           (_) ->
                                                undefined
                                        end),
    %% Mock recovery_checkpoint to return undefined (no recovery checkpoint)
    meck:expect(ra_snapshot, recovery_checkpoint, fun(_) -> undefined end),
    meck:expect(ra_log, snapshot_state, fun ra_log_memory:snapshot_state/1),
    meck:expect(ra_log, set_snapshot_state, fun ra_log_memory:set_snapshot_state/2),
    meck:expect(ra_log, install_snapshot, fun ra_log_memory:install_snapshot/4),
    meck:expect(ra_log, recover_snapshot, fun ra_log_memory:recover_snapshot/1),
    meck:expect(ra_log, snapshot_index_term, fun ra_log_memory:snapshot_index_term/1),
    meck:expect(ra_log, fold, fun ra_log_memory:fold/5),
    meck:expect(ra_log, fold, fun  (A, B, C, D, E, _) ->
                                      ra_log_memory:fold(A, B, C, D, E)
                              end),
    meck:expect(ra_log, release_resources, fun ra_log_memory:release_resources/3),
    meck:expect(ra_log, overview, fun ra_log_memory:overview/1),
    meck:expect(ra_log, append_sync,
                fun({Idx, Term, _} = E, L0) ->
                        L1 = ra_log_memory:append(E, L0),
                        {L, _} = ra_log_memory:handle_event({written, Term, [Idx]}, L1),
                        L
                end),
    meck:expect(ra_log, write_config, fun ra_log_memory:write_config/2),
    meck:expect(ra_log, next_index, fun ra_log_memory:next_index/1),
    meck:expect(ra_log, has_pending, fun (_) -> false end),
    meck:expect(ra_log, append, fun ra_log_memory:append/2),
    meck:expect(ra_log, write, fun ra_log_memory:write/2),
    meck:expect(ra_log, write_sparse, fun ra_log_memory:write_sparse/3),
    meck:expect(ra_log, handle_event, fun ra_log_memory:handle_event/2),
    meck:expect(ra_log, last_written, fun ra_log_memory:last_written/1),
    meck:expect(ra_log, last_index_term, fun ra_log_memory:last_index_term/1),
    meck:expect(ra_log, set_last_index, fun ra_log_memory:set_last_index/2),
    meck:expect(ra_log, fetch_term, fun ra_log_memory:fetch_term/2),
    meck:expect(ra_log, exists,
                fun ({Idx, Term}, L) ->
                        case ra_log_memory:fetch_term(Idx, L) of
                            {Term, Log} -> {true, Log};
                            {_, Log} -> {false, Log}
                        end
                end),
    meck:expect(ra_log, update_release_cursor,
                fun ra_log_memory:update_release_cursor/5),
    ok.

init_test(_Config) ->
    #{cluster := Cluster,
      current_term := CurrentTerm,
      log := Log0} = Base = base_state(3, ?FUNCTION_NAME),
    Id = ra_server:id(Base),
    UId = ra_server:uid(Base),

    % ensure it is written to the log
    InitConf = #{cluster_name => init,
                 id => Id,
                 uid => UId,
                 log_init_args => #{uid => <<>>},
                 machine => {module, ?FUNCTION_NAME, #{}},
                 initial_members => []}, % init without known peers
    % new
    #{current_term := 0,
      voted_for := undefined} = ra_server_init(InitConf),
    % previous data
    ok = ra_log_meta:store(ra_log_meta, UId, voted_for, some_server),
    ok = ra_log_meta:store(ra_log_meta, UId, current_term, CurrentTerm),
    meck:expect(ra_log, init, fun (_) -> Log0 end),
    #{current_term := 5,
      voted_for := some_server} = ra_server_init(InitConf),
    % snapshot
    SnapshotMeta = #{index => 3, term => 5,
                     cluster => dehydrate_cluster(Cluster),
                     machine_version => 1},
    SnapshotData = "hi1+2+3",
    {ok, Log1, _} = ra_log_memory:install_snapshot({3, 5},
                                                   ?MODULE, [], Log0),
    LogS = ra_log:set_snapshot_state({SnapshotMeta, SnapshotData}, Log1),
    meck:expect(ra_log, init, fun (_) -> LogS end),
    #{current_term := 5,
      commit_index := 3,
      machine_state := "hi1+2+3",
      cluster := ClusterOut,
      voted_for := some_server} = ra_server_init(InitConf),
    ?assertEqual(dehydrate_cluster(Cluster), dehydrate_cluster(ClusterOut)),
    ok.

recover_restores_cluster_changes(_Config) ->
    N1 = ?N1, N2 = ?N2,
    InitConf = #{cluster_name => ?FUNCTION_NAME,
                 id => N1,
                 uid => <<"n1">>,
                 log_init_args => #{uid => <<>>},
                 machine => {simple, fun erlang:'+'/2, 0},
                 initial_members => []}, % init without known peers
    % new
    {leader, State00, _} =
    ra_server:handle_candidate(#request_vote_result{term = 1,
                                                    vote_granted = true},
                               (ra_server_init(InitConf))#{votes => 0,
                                                           current_term => 1,
                                                           voted_for => N1}),
    {leader, State0 = #{cluster := Cluster0,
                        current_term := 1}, _} =
        ra_server:handle_leader({command, {noop, meta(), 0}}, State00),
    ?assert(maps:size(Cluster0) =:= 1),
    {leader, State, _} = ra_server:handle_leader(written_evt(1, {1, 1}), State0),
    ?assertMatch(#{current_term := 1,
                   last_applied := 1}, State),
    ?assertMatch(#{cluster_change_permitted := true}, State),

    % n2 joins
    {leader, #{cluster := Cluster,
               log := Log0}, _Effs} =
        ra_server:handle_leader({command, {'$ra_join', meta(),
                                           N2, await_consensus}}, State),
    {LIdx, _} = ra_log:last_index_term(Log0),
    ?assertEqual(2, maps:size(Cluster)),
    % intercept ra_log:init call to simulate persisted log data
    % ok = meck:new(ra_log, [passthrough]),
    meck:expect(ra_log, init, fun (_) -> Log0 end),
    meck:expect(ra_log_meta, fetch,
                fun (_, _, last_applied, 0) ->
                        LIdx - 1;
                        % element(1, ra_log:last_index_term(Log0));
                    (_, _, _, Def) ->
                        Def
                end),

    #{cluster := #{?N1 := _, N2 := _}} = ra_server_init(InitConf),
    ok.

%% A server recovers an uncommitted cluster change from its log. A new leader
%% then overwrites that entry with an entry that is not a cluster change. The
%% server must revert to the cluster from before the change.
recovered_cluster_change_overwritten(_Config) ->
    N1 = ?N1, N2 = ?N2,
    InitConf = #{cluster_name => ?FUNCTION_NAME,
                 id => N1,
                 uid => <<"n1">>,
                 log_init_args => #{uid => <<>>},
                 machine => {simple, fun erlang:'+'/2, 0},
                 initial_members => []},
    {leader, State00, _} =
        ra_server:handle_candidate(#request_vote_result{term = 1,
                                                        vote_granted = true},
                                   (ra_server_init(InitConf))#{votes => 0,
                                                               current_term => 1,
                                                               voted_for => N1}),
    {leader, State0, _} =
        ra_server:handle_leader({command, {noop, meta(), 0}}, State00),
    {leader, State, _} = ra_server:handle_leader(written_evt(1, {1, 1}), State0),

    %% N1 appends a cluster change that adds N2 at index 2. The change does
    %% not commit.
    {leader, #{log := Log0}, _} =
        ra_server:handle_leader({command, {'$ra_join', meta(),
                                           N2, await_consensus}}, State),
    {2, 1} = ra_log:last_index_term(Log0),

    %% N1 restarts. The commit index is 1, so recovery applies the cluster
    %% change at index 2 with cluster_scan_fun/2.
    meck:expect(ra_log, init, fun (_) -> Log0 end),
    meck:expect(ra_log_meta, fetch,
                fun (_, _, last_applied, 0) -> 1;
                    (_, _, _, Def) -> Def
                end),
    Recovered = ra_server_init(InitConf),
    ?assertMatch(#{cluster := #{N1 := _, N2 := _},
                   cluster_index_term := {2, 1}}, Recovered),

    %% N2 is leader in term 2 and overwrites index 2 with a normal command.
    AER = #append_entries_rpc{term = 2, leader_id = N2,
                              prev_log_index = 1,
                              prev_log_term = 1,
                              leader_commit = 1,
                              entries = [{2, 2, usr(<<"overwrite">>)}]},
    {_, Reverted, _} = ra_server:handle_follower(AER, Recovered),
    ?assertEqual([N1], maps:keys(maps:get(cluster, Reverted))),
    ok.

election_timeout(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    State = base_state(3, ?FUNCTION_NAME),
    Msg = election_timeout,
    % follower
    {pre_vote, #{current_term := 5, votes := 0,
                 pre_vote_token := Token},
     [{next_event, cast, #pre_vote_result{term = 5, token = Token,
                                          vote_granted = true}},
      {send_vote_requests,
       [{N2, #pre_vote_rpc{term = 5, token = Token,
                           last_log_index = 3,
                           last_log_term = 5,
                           candidate_id = N1}},
        {N3, _}]}]} =
        ra_server:handle_follower(Msg, State),

    % non-voters ignore election_timeout
    NVState = State#{membership => promotable},
    {follower, NVState, []} = ra_server:handle_follower(Msg, NVState),
    {await_condition, NVState, []} = ra_server:handle_await_condition(Msg, NVState),

    % pre_vote
    {pre_vote, #{current_term := 5, votes := 0,
                 pre_vote_token := Token1},
     [{next_event, cast, #pre_vote_result{term = 5, token = Token1,
                                          vote_granted = true}},
      {send_vote_requests,
       [{N2, #pre_vote_rpc{term = 5, token = Token1,
                           last_log_index = 3,
                           last_log_term = 5,
                           candidate_id = N1}},
        {N3, _}]}]} =
        ra_server:handle_pre_vote(Msg, State),

    %% assert tokens are not the same
    ?assertNotEqual(Token, Token1),

    % candidate
    VoteRpc = #request_vote_rpc{term = 6, candidate_id = N1,
                                last_log_index = 3, last_log_term = 5},
    VoteForSelfEvent = {next_event, cast,
                        #request_vote_result{term = 6, vote_granted = true}},
    {candidate, #{current_term := 6, votes := 0},
     [VoteForSelfEvent, {send_vote_requests, [{N2, VoteRpc}, {N3, VoteRpc}]}]} =
        ra_server:handle_candidate(Msg, State),
    ok.

follower_aer_1(_Config) ->
    % Scenario 1
    N1 = ?N1,
    Self = N1,

    % AER with index [1], commit = 0, commit_index = 0
    Init = empty_state(3, n1),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 0,
                               entries = [entry(1, 1, one)]},
    {follower, State1 = #{leader_id := N1, current_term := 1,
                          commit_index := 0, last_applied := 0}, _} =
    ra_server:handle_follower(AER1, Init),

    % AER with index [2], leader_commit = 1, commit_index = 1
    AER2 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 1,
                               prev_log_term = 1, leader_commit = 1,
                               entries = [entry(2, 1, two)]},
    {follower, State2 = #{leader_id := N1, current_term := 1,
                          commit_index := 1, last_applied := 1,
                          %% validate entry was applied to machine
                          machine_state := {simple, _, one}},
     _} = ra_server:handle_follower(AER2, State1),

    % {written, 1} -> last_applied: 1 - replies with last_index = 1, next_index = 3
    {follower, State3 = #{leader_id := N1, current_term := 1,
                          commit_index := 1, last_applied := 1,
                          machine_state := {simple, _, one}},
     [{cast, N1, {Self, #append_entries_reply{next_index = 3,
                                              last_term = 1,
                                              last_index = 1}}}]}
        = ra_server:handle_follower(written_evt(1, {1, 1}), State2),

    % AER with index [3], commit = 3 -> commit_index = 3
    AER3 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 2,
                               prev_log_term = 1, leader_commit = 3,
                               entries = [entry(3, 1, tre)]},
    {follower, State4 = #{leader_id := N1, current_term := 1,
                          commit_index := 3, last_applied := 3,
                          machine_state := {simple, _, tre}},
     _} = ra_server:handle_follower(AER3, State3),

    % {written, 2} -> last_applied: 3, commit_index = 3 reply = 2, next_index = 4
    {follower, State5 = #{leader_id := N1, current_term := 1,
                          commit_index := 3, last_applied := 3,
                          machine_state := {_, _, tre}},
     [{cast, N1, {Self, #append_entries_reply{next_index = 4,
                                              last_term = 1,
                                              last_index = 2}}}]}
        = ra_server:handle_follower(written_evt(1, {2, 2}), State4),

    ok = logger:set_primary_config(level, all),
    % AER with index [] -> last_applied: 2 - replies with last_index = 2,
        % next_index = 4
    % empty AER before {written, 3} is received
    AER4 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 3,
                               prev_log_term = 1, leader_commit = 3,
                               entries = []},
    {follower, State6 = #{leader_id := N1, current_term := 1,
                          commit_index := 3, last_applied := 3,
                          machine_state := {simple, _, tre}},
     [{cast, N1, {Self, #append_entries_reply{next_index = 4,
                                              last_term = 1,
                                              last_index = 2}}} | _]}
        = ra_server:handle_follower(AER4, State5),

    % {written, 3} -> commit_index = 3, last_applied = 3 : reply last_index = 3
    {follower, #{leader_id := N1, current_term := 1,
                 commit_index := 3, last_applied := 3,
                 machine_state := {_, _, tre}},
     [{cast, N1, {Self, #append_entries_reply{next_index = 4,
                                              last_term = 1,
                                              last_index = 3}}}]}
        = ra_server:handle_follower(written_evt(1, {3, 3}), State6),
    ok.

follower_aer_2(_Config) ->
    N1 = ?N1, N2 = ?N2,
    % Scenario 2
    % empty AER applies previously replicated entry
    % AER with index [1], leader_commit = 0
    Init = empty_state(3, n2),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 0,
                               entries = [entry(1, 1, one)]},
    {follower, State1 = #{leader_id := N1, current_term := 1,
                          commit_index := 0, last_applied := 0},
     _} = ra_server:handle_follower(AER1, Init),

    % {written, 1} -> last_applied: 0, reply: last_applied = 1, next_index = 2
    {follower, State2 = #{leader_id := N1, current_term := 1,
                          commit_index := 0, last_applied := 0,
                          machine_state := {simple, _, <<>>}},
     [{cast, N1, {N2, #append_entries_reply{next_index = 2,
                                            last_term = 1,
                                            last_index = 1}}}]}
        = ra_server:handle_follower(written_evt(1, {l, 1}), State1),

    % AER with index [], leader_commit = 1 -> last_applied: 1, reply: last_index = 1, next_index = 2
    AER2 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 1,
                               prev_log_term = 1, leader_commit = 1,
                               entries = []},
    {follower, #{leader_id := N1, current_term := 1,
                 commit_index := 1, last_applied := 1,
                 machine_state := {simple, _, one}},
     _} = ra_server:handle_follower(AER2, State2),
    ok.

follower_aer_3(_Config) ->
    N1 = ?N1, N2 = ?N2,
    % Scenario 3
    % AER with index [1], commit_index = 1
    Init = empty_state(3, n2),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 1,
                               entries = [entry(1, 1, one)]},
    {follower, State1 = #{leader_id := N1, current_term := 1,
                          commit_index := 1, last_applied := 1},
     _} = ra_server:handle_follower(AER1, Init),
    % {written, 1} -> last_applied: 1 - reply: last_index = 1, next_index = 2
    {follower, State2 = #{leader_id := N1, current_term := 1,
                          commit_index := 1, last_applied := 1,
                          machine_state := {simple, _, one}},
     [{cast, N1, {N2, #append_entries_reply{next_index = 2,
                                            last_term = 1,
                                            last_index = 1}}}]}
        = ra_server:handle_follower(written_evt(1, {1, 1}), State1),
    % AER with index [3] -> last_applied = 1 - reply(false):
    % last_index, 1, next_index = 2
    AER2 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 2,
                               prev_log_term = 1, leader_commit = 3,
                               entries = [entry(3, 1, tre)]},
    {await_condition, State3 = #{leader_id := N1, current_term := 1,
                                 commit_index := 1, last_applied := 1},
     [{cast, N1, {N2, #append_entries_reply{next_index = 2,
                                            success = false,
                                            last_term = 1,
                                            last_index = 1}}},
      {record_leader_msg, N1}]}
        = ra_server:handle_follower(AER2, State2),
    % AER with index [2,3,4], commit_index = 3 -> commit_index = 3
    AER3 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 1,
                               prev_log_term = 1, leader_commit = 3,
                               entries = [
                                          entry(2, 1, two),
                                          entry(3, 1, tre),
                                          entry(4, 1, for)
                                         ]},
    {follower, State4 = #{leader_id := N1, current_term := 1,
                          commit_index := 3, last_applied := 3}, _}
    = ra_server:handle_follower(AER3, State3),
    % {written, 4} -> last_applied: 3 - reply: last_index = 4, next_index = 5
    {follower, State5 = #{leader_id := N1, current_term := 1,
                          commit_index := 3, last_applied := 3,
                          machine_state := {_, _, tre}},
     [{cast, N1, {N2, #append_entries_reply{next_index = 5,
                                            success = true,
                                            last_term = 1,
                                            last_index = 4}}} | _]}
    = ra_server:handle_follower(written_evt(1, {4, 4}), State4),

    % AER with index [2,3,4], commit_index = 4
    % async failed AER reverted back leader's next_index for follower
    % however an updated commit index is now known
    AER4 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 1,
                               prev_log_term = 1, leader_commit = 4,
                               entries = [
                                          entry(2, 1, two),
                                          entry(3, 1, tre),
                                          entry(4, 1, for)
                                         ]},
    {follower, #{leader_id := N1, current_term := 1, commit_index := 4,
                 last_applied := 4, machine_state := {_, _, for}}, _}
    = ra_server:handle_follower(AER4, State5),
    % TODO: scenario where the batch is partially already seen and partiall not
    % + increments commit_index
    ok.

follower_aer_4(_Config) ->
    N1 = ?N1, N2 = ?N2,
    % Scenario 4 - commit index
    % AER with index [1,2,3,4], commit_index = 10 -> commit_index = 4,
    % last_applied = 4
    % follower catching up scenario
    Init = empty_state(3, n2),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 10,
                               entries = [
                                          entry(1, 1, one),
                                          entry(2, 1, two),
                                          entry(3, 1, tre),
                                          entry(4, 1, for)
                                         ]},
    {follower, State1 = #{leader_id := N1, current_term := 1,
                          commit_index := 10, last_applied := 4},
     _} = ra_server:handle_follower(AER1, Init),
    % {written, 4} -> last_applied = 4, commit_index = 4
    {follower, _State2 = #{leader_id := N1, current_term := 1,
                           commit_index := 10, last_applied := 4,
                           machine_state := {_, _, for}},
     [{cast, N1, {N2, #append_entries_reply{next_index = 5,
                                            last_term = 1,
                                            last_index = 4}}}]}
        = ra_server:handle_follower(written_evt(1, {4, 4}), State1),
    % AER with index [5], commit_index = 10 -> last_applied = 4, commit_index = 5
    ok.

follower_aer_5(_Config) ->
    N1 = ?N1, N5 = ?N5,
    %% Scenario
    %% Leader with smaller log is elected and sends empty aer
    %% Follower should truncate it's log and reply with an appropriate
    %% next index
    Init = empty_state(3, n2),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 2,
                               entries = [
                                          entry(1, 1, one),
                                          entry(2, 1, two),
                                          entry(3, 1, tre),
                                          entry(4, 1, for)
                                         ]},
    %% set up follower state
    {follower, State00, _} = ra_server:handle_follower(AER1, Init),
    %% TODO also test when written even occurs after
    {follower, State0, _} =
    ra_server:handle_follower(written_evt(1, {4, 4}), State00),
    % now an AER from another leader in a higher term is received
    % This is what the leader sends immediately before committing it;s noop
    AER2 = #append_entries_rpc{term = 2, leader_id = N5, prev_log_index = 3,
                               prev_log_term = 1, leader_commit = 3,
                               entries = []},
    {follower, _State1, Effects} = ra_server:handle_follower(AER2, State0),
    {cast, N5, {_, M}} = hd(Effects),
    ?assertMatch(#append_entries_reply{next_index = 4,
                                       last_term = 1,
                                       last_index = 3}, M),
    ok.

follower_aer_6(_Config) ->
    N1 = ?N1, N5 = ?N5,
    %% Scenario
    %% Leader with smaller log is elected and sends empty aer
    %% Follower should truncate it's log and reply with an appropriate
    %% next index
    Init = empty_state(3, n2),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1,
                               prev_log_index = 0,
                               prev_log_term = 0,
                               leader_commit = 3,
                               entries = [
                                          entry(1, 1, one),
                                          entry(2, 1, two),
                                          entry(3, 1, tre),
                                          entry(4, 1, for)
                                         ]},
    %% set up follower state
    {follower, State00, _} = ra_server:handle_follower(AER1, Init),
    %% TODO also test when written even occurs after
    {follower, #{last_applied := 3} = State0, _} =
        ra_server:handle_follower(written_evt(1, {4, 4}), State00),
    % now an AER from another leader in a higher term is received
    % This is what the leader sends immediately before committing it;s noop
    AER2 = #append_entries_rpc{term = 2, leader_id = N5,
                               prev_log_index = 3,
                               prev_log_term = 1,
                               leader_commit = 3,
                               entries = []},
    {follower, _State1, Effects} = ra_server:handle_follower(AER2, State0),
    {cast, N5, {_, M}} = hd(Effects),
    ?assertMatch(#append_entries_reply{next_index = 4,
                                       last_term = 1,
                                       last_index = 3}, M),
    ok.

follower_aer_7(_Config) ->
    N1 = ?N1, N5 = ?N5,
    %% Scenario
    %% Leader with smaller log is elected and sends empty aer
    %% Follower should truncate it's log and reply with an appropriate
    %% next index
    Init = empty_state(3, n2),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1,
                               prev_log_index = 0,
                               prev_log_term = 0,
                               leader_commit = 3,
                               entries = [
                                          entry(1, 1, one),
                                          entry(2, 1, two),
                                          entry(3, 1, tre),
                                          entry(4, 1, for)
                                         ]},
    %% set up follower state
    {follower, State00, _} = ra_server:handle_follower(AER1, Init),
    %% TODO also test when written even occurs after
    {follower, #{last_applied := 3} = State0, _} =
        ra_server:handle_follower(written_evt(1, {4, 4}), State00),
    % now an AER from another leader in a higher term is received
    % This is what the leader sends immediately before committing it;s noop
    AER2 = #append_entries_rpc{term = 2,
                               leader_id = N5,
                               prev_log_index = 3,
                               prev_log_term = 1,
                               leader_commit = 4,
                               entries = [
                                          entry(4, 2, for2)
                                         ]},
    {follower, State1, _} = ra_server:handle_follower(AER2, State0),
    {follower, #{last_applied := 4} = _State, Effects} =
        ra_server:handle_follower(written_evt(2, {4, 4}), State1),
    {cast, N5, {_, M}} = hd(Effects),
    ?assertMatch(#append_entries_reply{next_index = 5,
                                       last_term = 2,
                                       last_index = 4}, M),
    ok.

follower_aer_diverged(_Config) ->
    State0 = (base_state(3, ?FUNCTION_NAME))#{last_applied => 2,
                                              commit_index => 2},
    %% the leader sends an rpc with old entries the diverged follower already
    %% has
    AER = #append_entries_rpc{term = 6,
                              leader_id = ?N1,
                              prev_log_index = 1,
                              prev_log_term = 1, % higher log term
                              leader_commit = 3,
                              entries = [
                                         {2, 3, usr(<<"hi2">>)}
                                        ]},
    {follower, State1, Effects} = ra_server:handle_follower(AER, State0),
    ?assertMatch([{cast,_,
                   {_, #append_entries_reply{success = true,
                                             next_index = 3}}} | _],
                 Effects),
    %% ensure the follower does not incorrectly apply the diverged entry at 3
    ?assertMatch(#{last_applied := 2,
                   commit_index := 2}, State1),

    %% leader will send empty rpc
    AER2 = #append_entries_rpc{term = 6,
                               leader_id = ?N1,
                               prev_log_index = 3,
                               prev_log_term = 6, %% higher log term
                               leader_commit = 3,
                               entries = []},
    {await_condition, State2, Effects2} = ra_server:handle_follower(AER2, State1),
    ?assertMatch([{cast,_,
                   {_, #append_entries_reply{success = false,
                                             next_index = 3}}} | _],
                 Effects2),
    AER3 = #append_entries_rpc{term = 6,
                               leader_id = ?N1,
                               prev_log_index = 2,
                               prev_log_term = 3,
                               leader_commit = 3,
                               entries = [
                                          {3, 6, usr(<<"hi3b">>)}
                                         ]},
    {follower, State3, Effects3} = ra_server:handle_follower(AER3, State2),
    ?assertMatch(#{last_applied := 3,
                   commit_index := 3}, State3),
    ?assertMatch([{aux, eval}, {record_leader_msg, _}], Effects3),
    ok.

follower_aer_term_mismatch(_Config) ->
    State = (base_state(3, ?FUNCTION_NAME))#{last_applied => 2,
                                             commit_index => 3},
    AE = #append_entries_rpc{term = 6,
                             leader_id = ?N1,
                             prev_log_index = 3,
                             prev_log_term = 6, % higher log term
                             leader_commit = 3},

    % term mismatch scenario follower has index 3 but for different term
    % rewinds back to last_applied + 1 as next index and enters await condition
    {await_condition, #{condition := _},
     [{_, _, {_, Reply}} | _]} = ra_server:handle_follower(AE, State),
    ?assertMatch(#append_entries_reply{term = 6,
                                       success = false,
                                       next_index = 3,
                                       last_index = 2,
                                       last_term = 3}, Reply),
                 ok.

follower_aer_term_mismatch_then_snapshot(_Config) ->
    %% after a term mismatch the follower asks for a resend from
    %% last_applied + 1 but the stale entries remain in the log. A snapshot
    %% from the leader above last_applied but not above the stale log tail
    %% must still end the catch-up condition
    State0 = (base_state(3, ?FUNCTION_NAME))#{last_applied => 2,
                                              commit_index => 3},
    AE = #append_entries_rpc{term = 6,
                             leader_id = ?N1,
                             prev_log_index = 3,
                             prev_log_term = 6,
                             leader_commit = 3},
    {await_condition, #{condition := _} = State, _} =
        ra_server:handle_follower(AE, State0),
    ISRpc = #install_snapshot_rpc{term = 6, leader_id = ?N1,
                                  chunk_state = {1, last},
                                  meta = #{index => 3,
                                           term => 6,
                                           cluster => #{},
                                           machine_version => 0},
                                  data = []},
    {follower, State1, [{next_event, ISRpc}]} =
        ra_server:handle_await_condition(ISRpc, State),
    ?assertNot(maps:is_key(condition, State1)),
    %% a snapshot at or below last_applied must not end the condition
    {await_condition, _, []} =
        ra_server:handle_await_condition(
          ISRpc#install_snapshot_rpc{meta = #{index => 2,
                                              term => 5,
                                              cluster => #{},
                                              machine_version => 0}},
          State),
    ok.

follower_aer_term_mismatch_at_snapshot(_Config) ->
    %% case where the last correct entry in the log is the snapshot
    State0 = (base_state(3, ?FUNCTION_NAME))#{last_applied => 3,
                                              commit_index => 3
                                             },
    Log0 = maps:get(log, State0),
    {ok, Log,_} = ra_log_memory:install_snapshot({3, 5}, ?MODULE, [], Log0),
    State = maps:put(log, Log, State0),

    %% append entries from the current leader in the current term
    AER = #append_entries_rpc{term = 5,
                              leader_id = ?N1,
                              prev_log_index = 3,
                              prev_log_term = 5, % same log term
                              leader_commit = 3,
                              entries = [
                                         {4, 5, usr(<<"hi4">>)},
                                         {5, 5, usr(<<"hi4">>)},
                                         {6, 5, usr(<<"hi4">>)}
                                        ]},
    {follower, State1, _} = ra_server:handle_follower(AER, State),
    ?assertMatch(#{last_applied := 3,
                   commit_index := 3}, State1),
    {follower, State2,
     [{cast, _, {_, #append_entries_reply{term = 5,
                                          success = true,
                                          next_index = 7}}}]}
        = ra_server:handle_follower(written_evt(5, {4, 6}), State1),

    %% a new leader deposes the old one and the uncommitted entries must be
    %% truncated down to the snapshot index
    AER1 = #append_entries_rpc{term = 6, % higher term
                               leader_id = ?N2,
                               prev_log_index = 3,
                               prev_log_term = 5, % same log term
                               leader_commit = 3,
                               entries = []},

    % term mismatch scenario follower has index 3 but for different term
    % rewinds back to last_applied + 1 as next index and enters await condition
    {follower, State3,
     [{cast, _, {_, #append_entries_reply{term = 6,
                                          success = true,
                                          next_index = 4,
                                          last_index = 3,
                                          last_term = 5}}} | _]}
        = ra_server:handle_follower(AER1, State2),
    ?assertMatch(#{last_applied := 3,
                   commit_index := 3}, State3),
     ok.

follower_aer_term_mismatch_snapshot(_Config) ->
    %% case when we have to revert all the way back to a snapshot
    State0 = (base_state(3, ?FUNCTION_NAME))#{last_applied => 3,
                                              commit_index => 3
                                             },

    Log0 = maps:get(log, State0),
    % Meta = #{index => 3,
    %          term => 5,
    %          cluster => #{},
    %          machine_version => 1},
    % Data = <<"hi3">>,

    {ok, Log1, _} = ra_log_memory:install_snapshot({3, 5}, ?MODULE, [], Log0),
    % Log = ra_log_memory:set_snapshot_state({Meta, Data}, Log1),
    Log = Log1,
    State = maps:put(log, Log, State0),

    AE = #append_entries_rpc{term = 6,
                             leader_id = ?N1,
                             prev_log_index = 3,
                             prev_log_term = 6, % higher log term
                             leader_commit = 3},

    % term mismatch scenario follower has index 3 but for different term
    % rewinds back to last_applied + 1 as next index and enters await condition
    {await_condition, #{condition := _},
     [{_, _, {_, Reply}} | _]} = ra_server:handle_follower(AE, State),

    ?assertMatch(#append_entries_reply{term = 6,
                                       success = false,
                                       next_index = 4,
                                       last_index = 3,
                                       last_term = 5}, Reply),
                 ok.

follower_handles_append_entries_rpc(_Config) ->
    N1 = ?N1,
    State = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1},
    EmptyAE = #append_entries_rpc{term = 5,
                                  leader_id = ?N1,
                                  prev_log_index = 3,
                                  prev_log_term = 5,
                                  leader_commit = 3},


    % success case - everything is up to date leader id got updated
    {follower, #{leader_id := N1, current_term := 5}, _} =
        ra_server:handle_follower(EmptyAE, State),

    % success case when leader term is higher
    % reply term should be updated
    % replies for empty rpcs are sent immediately
   {follower, #{leader_id := N1, current_term := 6} = _State1,
        [{cast, N1, {N1, #append_entries_reply{term = 6, success = true,
                                               next_index = 4, last_index = 3,
                                               last_term = 5}}} | _]}
       = ra_server:handle_follower(EmptyAE#append_entries_rpc{term = 6}, State),

    % reply false if term < current_term (5.1)
    {follower, _, [{cast, N1, {N1, #append_entries_reply{term = 5, success = false}}}]}
        = ra_server:handle_follower(EmptyAE#append_entries_rpc{term = 4}, State),

    % reply false if log doesn't contain a term matching entry at prev_log_index
    {await_condition, _,
     [{cast, N1, {N1, #append_entries_reply{term = 5, success = false}}},
      %% it was still a valid leader message only that we need to back up a bit
      {record_leader_msg, _}]}
        = ra_server:handle_follower(EmptyAE#append_entries_rpc{prev_log_index = 4},
                                    State),
    % there is an entry but not with a matching term
    {await_condition, _, [{cast, N1, {N1, #append_entries_reply{term = 5, success = false}}},
                          {record_leader_msg, _}]}
        = ra_server:handle_follower(EmptyAE#append_entries_rpc{prev_log_term = 4},
                                    State),

    % truncate/overwrite if a existing entry conflicts (diff term) with
    % a new one (5.3)
    AE = #append_entries_rpc{term = 5, leader_id = ?N1,
                             prev_log_index = 1, prev_log_term = 1,
                             leader_commit = 2,
                             entries = [{2, 4, {'$usr', meta(), <<"hi">>,
                                                after_log_append}}]},

    {follower,  #{log := Log},
     [{cast, N1, {N1, #append_entries_reply{term = 5, success = true,
                                            next_index = 3, last_index = 2,
                                            last_term = 4}}}]}
    = begin
          {follower, Inter3, _} =
              ra_server:handle_follower(AE, State#{last_applied => 1}),
          ra_server:handle_follower(written_evt(4, {2, 2}), Inter3)
      end,
    [{0, 0, undefined},
     {1, 1, _}, {2, 4, _}] = ra_log_memory:to_list(Log),

    % append new entries not in the log
    % if leader_commit > the last entry received ensure last_applied does not
    % match commit_index
    % ExpectedLogEntry = usr(<<"hi4">>),
    {follower, #{commit_index := 5, last_applied := 4,
                 machine_state := <<"hi4">>},
     [{cast, N1, {N1, #append_entries_reply{term = 5, success = true,
                                            last_index = 4,
                                            last_term = 5}}}]}
    = begin
          {follower, Inter4, _}
        = ra_server:handle_follower(
            EmptyAE#append_entries_rpc{entries = [{4, 5, usr(<<"hi4">>)}],
                                       leader_commit = 5},
            State#{commit_index => 1, last_applied => 1,
                   machine_state => <<"hi1">>}),
          ra_server:handle_follower(written_evt(5, {4, 4}), Inter4)
      end,
    ok.

follower_catchup_condition(_Config) ->
    N1 = ?N1,
    State0 = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1},
    EmptyAE = #append_entries_rpc{term = 5,
                                  leader_id = N1,
                                  prev_log_index = 3,
                                  prev_log_term = 5,
                                  leader_commit = 3},

    % from follower to await condition
    {await_condition, State = #{condition := _}, _} =
    ra_server:handle_follower(EmptyAE#append_entries_rpc{term = 5,
                                                         prev_log_index = 4},
                              State0),

    % append entry with a lower leader term should not enter await condition
    % even if prev_log_index is higher than last index
    {follower, _, [_]}
    = ra_server:handle_follower(EmptyAE#append_entries_rpc{term = 4,
                                                           prev_log_index = 4},
                                State),

    % append entry when prev log index exists but the term is different should
    % not also enter await condition as it then rewinds and request resends
    % of all log entries since last known commit index
    {await_condition, _, [_, _]}
    = ra_server:handle_follower(EmptyAE#append_entries_rpc{term = 6,
                                                           prev_log_term = 4,
                                                           prev_log_index = 3},
                                State),

    % append entry when term is ok but there is a gap should remain in await
    % condition we do not want to send a reply here
    {await_condition, _, []} =
    ra_server:handle_await_condition(EmptyAE#append_entries_rpc{term = 5,
                                                                prev_log_index = 4},
                                     State),

    % success case - it transitions back to follower state
    {follower, _, [{next_event, EmptyAE}]} =
        ra_server:handle_await_condition(EmptyAE, State),


    ISRpc = #install_snapshot_rpc{term = 99, leader_id = N1,
                                  chunk_state = {1, last},
                                  meta = #{index => 99,
                                           term => 99,
                                           cluster => #{},
                                           machine_version => 0},
                                  data = []},
    {follower, _, [_NextEvent]} =
        ra_server:handle_await_condition(ISRpc, State),

    {await_condition, _, []} =
        ra_server:handle_await_condition(written_evt(99, {99, 99}),
                                         State),

    Msg = #request_vote_rpc{candidate_id = ?N2, term = 6, last_log_index = 3,
                            last_log_term = 5},
    {follower, State, [{next_event, Msg}]} =
        ra_server:handle_await_condition(Msg, State),
    {follower, _, [{cast, N1, {N1, #append_entries_reply{success = false,
                                                         next_index = 4}}},
                   {record_leader_msg, _}]}
    = ra_server:handle_await_condition(await_condition_timeout, State),

    {pre_vote, _, _} = ra_server:handle_await_condition(election_timeout, State),
    ok.


wal_down_condition_follower(_Config) ->
    N1 = ?N1,
    State0 = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1},
    EmptyAE = #append_entries_rpc{term = 5,
                                  leader_id = N1,
                                  prev_log_index = 3,
                                  prev_log_term = 5,
                                  leader_commit = 3},

    % meck:new(ra_log, [passthrough]),
    meck:expect(ra_log, write, fun (_Es, _L) -> {error, wal_down} end),
    meck:expect(ra_log, can_write, fun (_L) -> false end),

    % ra log fails
    {await_condition, State1 = #{condition := _}, [{record_leader_msg, _}]}
    = ra_server:handle_follower(EmptyAE#append_entries_rpc{entries = [{4, 5, yo}]},
                                State0),

    % stay in await condition as ra_log_wal is not available
    {await_condition, State2 = #{condition := _}, []}
    = ra_server:handle_await_condition(
        EmptyAE#append_entries_rpc{entries = [{4, 5, yo}]}, State1),

    meck:expect(ra_log, can_write, fun (_L) -> true end),
    % exit condition
    {follower, State, [_]}
        = ra_server:handle_await_condition(
            EmptyAE#append_entries_rpc{entries = [{4, 5, yo}]}, State2),
    ?assertNot(maps:is_key(condition, State)),
    ok.

wal_down_condition_leader(_Config) ->
    %% the leader should enter a short await condition then if that times out
    %% trigger a leader change. Only if running in clustered mode ofc.
    State0 = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1},
    Cmd = {'$usr', meta(), <<"hi4">>, after_log_append},
    % meck:new(ra_log, [passthrough]),
    meck:expect(ra_log, append, fun (_Es, _L) -> error(wal_down) end),
    meck:expect(ra_log, can_write, fun (_L) -> false end),

    %% when the wal is down the leader should transition to await_condition,
    %% on timeout a leader change effect should be emitted
    %% such that it can concede leadership in the interest of Ra cluster
    %% progress
    {await_condition,
     #{condition := #{predicate_fun := _,
                      transition_to := leader,
                      timeout :=
                      #{duration := 5000,
                        effects := [{next_event, cast,
                                     {transfer_leadership, _}}],
                        transition_to := leader}}} = State1, _}
        = ra_server:handle_leader({command, Cmd}, State0),

    ?assertEqual(5000, ra_server:get_condition_timeout(State1, 9999)),

    % if awaiting for the condition times out, return to the leader and begin transferring leadership
    % process
    {leader, #{} = State2, [{next_event, cast,
                             {transfer_leadership, _}}]}
        = ra_server:handle_await_condition(await_condition_timeout, State1),

    %% but not if the condition no longer manifests
    meck:expect(ra_log, append, fun (_Es, L) -> L end),
    meck:expect(ra_log, can_write, fun (_L) -> true end),
    {leader, #{} = State2, []}
        = ra_server:handle_await_condition(await_condition_timeout, State1),
    ok.

wal_down_condition_leader_commands(_Config) ->
    %% the leader should enter a short await condition then if that times out
    %% trigger a leader change. Only if running in clustered mode ofc.
    State0 = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1},
    Cmd = {'$usr', meta(), <<"hi4">>, after_log_append},
    % meck:new(ra_log, [passthrough]),
    meck:expect(ra_log, append, fun (_Es, _L) -> error(wal_down) end),
    meck:expect(ra_log, can_write, fun (_L) -> false end),

    %% when the wal is down the leader should transition to awai_condition,
    %% on timeout it should attempt a leader change effect should be emitted
    %% such that it can concede leadership in the interest of Ra cluster
    %% progress
    {await_condition,
     #{condition := #{predicate_fun := _,
                      transition_to := leader,
                      timeout := #{duration := 5000,
                                   effects := [{next_event, cast,
                                                {transfer_leadership, _}}],
                                   transition_to := leader}}} = _State1, _}
        = ra_server:handle_leader({command, Cmd}, State0),
    ok.

transfer_leadership(_Config) ->
    State0 = base_state(3, ?FUNCTION_NAME),
    N1 = ?N1,
    N2 = ?N2,
    N3 = ?N3,
    Unknown = {unknown, node()},

    %% transfer to self
    {leader, State0, [{reply, already_leader}]} =
        ra_server:handle_leader({transfer_leadership, N1}, State0),

    %% transfer to unknown member
    {leader, State0, [{reply, {error, unknown_member}}]} =
        ra_server:handle_leader({transfer_leadership, Unknown}, State0),

    %% transfer to non-voter
    Cluster0 = maps:get(cluster, State0),
    #{N2 := Peer2} = Cluster0,
    Peer2NonVoter = Peer2#{voter_status => #{membership => non_voter}},
    StateNonVoter = State0#{cluster => Cluster0#{N2 => Peer2NonVoter}},
    {leader, StateNonVoter, [{reply, {error, non_voter}}]} =
        ra_server:handle_leader({transfer_leadership, N2}, StateNonVoter),

    %% transfer to member that is not up to date
    #{N3 := Peer3} = Cluster0,
    Peer3Behind = Peer3#{match_index => 2, next_index => 3},
    StateBehind = State0#{cluster => Cluster0#{N3 => Peer3Behind}},
    {leader, StateBehind, [{reply, {error, not_up_to_date}}]} =
        ra_server:handle_leader({transfer_leadership, N3}, StateBehind),

    %% transfer to valid voter
    {await_condition,
     #{condition := #{predicate_fun := _,
                      timeout := #{effects := [],
                                   transition_to := leader}}} = _State1,
     [{reply, ok}, {send_msg, N2, election_timeout, cast}]} =
        ra_server:handle_leader({transfer_leadership, N2}, State0),

    ok.

update_release_cursor(_Config) ->
    State00 = #{cfg := Cfg} = (base_state(3, ?FUNCTION_NAME)),
    meck:expect(?FUNCTION_NAME, version, fun () -> 1 end),
    State0 = State00#{cfg => Cfg#cfg{machine_versions = [{1, 1}, {0, 0}]}},
    %% need to match on something for this macro
    ?assertMatch({#{cfg := #cfg{machine_version = 0}}, []},
                 ra_server:update_release_cursor(2, some_state, #{}, State0)),
    ok.

update_release_cursor_with_written_condition(_Config) ->
    State00 = #{cfg := Cfg} = (base_state(3, ?FUNCTION_NAME)),
    meck:expect(?FUNCTION_NAME, version, fun () -> 1 end),
    State0 = State00#{cfg => Cfg#cfg{machine_versions = [{1, 1}, {0, 0}]}},
    %% Mock last_written to return index 1
    meck:expect(ra_log, last_written, fun (_) -> {1, 5} end),
    %% Try to update release cursor at index 2 with written condition at index 2
    %% Since last_written is 1, this should be stashed
    Opts = #{condition => [{written, 2}]},
    {State1, []} = ra_server:update_release_cursor(2, some_state, Opts, State0),
    ?assertMatch(#{pending_release_cursor := {2, some_state, [{written, 2}]}}, State1),
    %% Now mock last_written to return index 2
    meck:expect(ra_log, last_written, fun (_) -> {2, 5} end),
    %% Try again with same condition - should process immediately
    {State2, _Effects} = ra_server:update_release_cursor(2, some_state, Opts, State0),
    ?assertNot(maps:is_key(pending_release_cursor, State2)),
    ok.

update_release_cursor_with_no_snapshot_sends_condition(_Config) ->
    State00 = #{cfg := Cfg} = (base_state(3, ?FUNCTION_NAME)),
    meck:expect(?FUNCTION_NAME, version, fun () -> 1 end),
    State0 = State00#{cfg => Cfg#cfg{machine_versions = [{1, 1}, {0, 0}]}},
    %% Add a peer with sending_snapshot status
    N2 = ?N2,
    Cluster = #{N2 => #{status => {sending_snapshot, self(), 1},
                        match_index => 0,
                        next_index => 1}},
    State1 = State0#{cluster => Cluster},
    %% Try to update release cursor with no_snapshot_sends condition
    %% Since there's a peer sending snapshot, this should be stashed
    Opts = #{condition => [no_snapshot_sends]},
    {State2, []} = ra_server:update_release_cursor(2, some_state, Opts, State1),
    ?assertMatch(#{pending_release_cursor := {2, some_state, [no_snapshot_sends]}}, State2),
    %% Now change peer status to normal
    Cluster2 = #{N2 => #{status => normal,
                         match_index => 0,
                         next_index => 1}},
    State3 = State0#{cluster => Cluster2},
    %% Try again - should process immediately
    {State4, _Effects} = ra_server:update_release_cursor(2, some_state, Opts, State3),
    ?assertNot(maps:is_key(pending_release_cursor, State4)),
    ok.

snapshot_cursor_waits_for_replication(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer0 = maps:get(N2, Cluster0),
    Peer = Peer0#{status => {sending_snapshot, self(), 0},
                  match_index => 0,
                  next_index => 1},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    {State2, []} = ra_server:update_release_cursor(
                     3, some_state, #{condition => [no_snapshot_sends]},
                     State1),
    Result = #install_snapshot_result{term = 5, last_index = 1, last_term = 1},
    {leader, State3, _} = ra_server:handle_leader({N2, Result}, State2),
    ?assertMatch(#{pending_release_cursor := {3, _, _},
                   cluster := #{N2 := #{snapshot_catchup := {3, _}}}}, State3),
    Reply = #append_entries_reply{term = 5, success = true,
                                  next_index = 3, last_index = 2,
                                  last_term = 3},
    {leader, State4, _} = ra_server:handle_leader({N2, Reply}, State3),
    ?assert(maps:is_key(pending_release_cursor, State4)),
    {State4a, []} = ra_server:update_release_cursor(
                      4, some_state, #{condition => [no_snapshot_sends]},
                      State4),
    ?assertMatch(#{pending_release_cursor := {4, _, _},
                   cluster := #{N2 := #{snapshot_catchup := {4, _}}}}, State4a),
    Reply2 = Reply#append_entries_reply{next_index = 4,
                                         last_index = 3, last_term = 5},
    {leader, State5, _} = ra_server:handle_leader({N2, Reply2}, State4a),
    ?assert(maps:is_key(pending_release_cursor, State5)),
    Reply3 = Reply#append_entries_reply{next_index = 5,
                                         last_index = 4, last_term = 5},
    {leader, State6, _} = ra_server:handle_leader({N2, Reply3}, State5),
    ?assertNot(maps:is_key(pending_release_cursor, State6)),
    ?assertNot(maps:is_key(snapshot_catchup,
                           maps:get(N2, maps:get(cluster, State6)))),
    ok.

snapshot_cursor_after_install(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer = (maps:get(N2, Cluster0))#{status => {sending_snapshot, self(), 0}},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    Result = #install_snapshot_result{term = 5, last_index = 1, last_term = 1},
    {leader, State2, _} = ra_server:handle_leader({N2, Result}, State1),
    ?assertMatch(#{cluster := #{N2 := #{snapshot_catchup := {pending, _}}}},
                 State2),
    {State3, []} = ra_server:update_release_cursor(
                     3, some_state, #{condition => [no_snapshot_sends]},
                     State2),
    ?assertMatch(#{pending_release_cursor := {3, _, _},
                   cluster := #{N2 := #{snapshot_catchup := {3, _}}}}, State3),
    ok.

snapshot_cursor_released_when_peer_disappears(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer = (maps:get(N2, Cluster0))#{status => normal,
                                    snapshot_catchup =>
                                        {3, erlang:monotonic_time(millisecond)}},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    {State2, []} = ra_server:update_release_cursor(
                     3, some_state, #{condition => [no_snapshot_sends]},
                     State1),
    State3 = ra_server:update_disconnected_peers(node(), nodedown, State2),
    {leader, State4, _} = ra_server:handle_leader(snapshot_catchup_timeout,
                                                  State3),
    ?assertNot(maps:is_key(pending_release_cursor, State4)),
    ?assertMatch(#{cluster := #{N2 := #{status := normal}}}, State4),
    ExpiredPeer = Peer#{snapshot_catchup =>
                            {3, erlang:monotonic_time(millisecond) - 120001}},
    State5 = State2#{cluster => Cluster0#{N2 => ExpiredPeer}},
    {leader, State6, _} = ra_server:handle_leader(snapshot_catchup_timeout,
                                                  State5),
    ?assertNot(maps:is_key(pending_release_cursor, State6)),
    ok.

snapshot_cursor_holds_suspended_peer(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer = (maps:get(N2, Cluster0))#{status => suspended,
                                    match_index => 1,
                                    snapshot_catchup =>
                                        {3, erlang:monotonic_time(millisecond)}},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    {State2, []} = ra_server:update_release_cursor(
                     3, some_state, #{condition => [no_snapshot_sends]},
                     State1),
    ?assert(maps:is_key(pending_release_cursor, State2)),
    State3 = ra_server:update_disconnected_peers(node(), nodedown, State2),
    {leader, State4, _} = ra_server:handle_leader(snapshot_catchup_timeout,
                                                  State3),
    ?assertNot(maps:is_key(pending_release_cursor, State4)),
    ?assertMatch(#{cluster := #{N2 := #{status := suspended}}}, State4),
    ok.

snapshot_cursor_already_installed(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer = (maps:get(N2, Cluster0))#{status =>
                                         {sending_snapshot, self(), 0}},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    {State2, []} = ra_server:update_release_cursor(
                     2, some_state, #{condition => [no_snapshot_sends]},
                     State1),
    Result = #install_snapshot_result{term = 5, last_index = 2,
                                      last_term = 3},
    {leader, State3, _} = ra_server:handle_leader({N2, Result}, State2),
    ?assertNot(maps:is_key(pending_release_cursor, State3)),
    ok.

snapshot_cursor_released_by_failed_aer(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer = (maps:get(N2, Cluster0))#{status => normal,
                                    match_index => 1,
                                    next_index => 2,
                                    snapshot_catchup =>
                                        {2, erlang:monotonic_time(millisecond)}},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    {State2, []} = ra_server:update_release_cursor(
                     2, some_state, #{condition => [no_snapshot_sends]},
                     State1),
    Reply = #append_entries_reply{term = 5, success = false,
                                  next_index = 3, last_index = 2,
                                  last_term = 3},
    {leader, State3, _} = ra_server:handle_leader({N2, Reply}, State2),
    ?assertNot(maps:is_key(pending_release_cursor, State3)),
    ?assertNot(maps:is_key(snapshot_catchup,
                           maps:get(N2, maps:get(cluster, State3)))),
    ok.

candidate_handles_append_entries_rpc(_Config) ->
    N1 = ?N1,
    State = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1},
    EmptyAE = #append_entries_rpc{term = 4,
                                  leader_id = ?N1,
                                  prev_log_index = 3,
                                  prev_log_term = 5,
                                  leader_commit = 3},
    % Lower term
    {candidate, _,
     [{cast, N1, {N1, #append_entries_reply{term = 5, success = false,
                                            last_index = 3, last_term = 5}}}]}
    = ra_server:handle_candidate(EmptyAE, State),
    ok.

append_entries_reply_success_promotes_nonvoter(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    NonVoter = #{membership => promotable, target => 3, uid => <<"uid">>},
    Cluster = #{N1 => new_peer_with(#{next_index => 5, match_index => 4}),
                N2 => new_peer_with(#{next_index => 1, match_index => 0,
                                      commit_index_sent => 3,
                                      voter_status => NonVoter}),
                N3 => new_peer_with(#{next_index => 2, match_index => 1})},
    State0 = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1,
                                              last_applied => 1,
                                              cluster => Cluster,
                                              machine_state => <<"hi1">>},
    Ack = #append_entries_reply{term = 5, success = true,
                                next_index = 4,
                                last_index = 3, last_term = 5},

    % doesn't progress commit_index, non voter ack doesn't raise majority
    {leader, #{cluster := #{N2 := #{next_index := 4,
                                    match_index := 3,
                                    voter_status := NonVoter}},
               commit_index := 1,
               last_applied := 1,
               machine_state := <<"hi1">>} = State1,
     [{next_event, info, pipeline_rpcs},
      {next_event, {command, {'$ra_join', _,
        #{id := N2,
          voter_status := #{membership := voter,
                            uid := <<"uid">>}},
        noreply}} = RaJoin}
     ]} = ra_server:handle_leader({N2, Ack}, State0),

    % pipeline to N3
    {leader, #{cluster := #{N3 := #{next_index := 4,
                                    match_index := 1}},
               commit_index := 1,
               last_applied := 1,
               machine_state := <<"hi1">>} = State2,
     [{send_rpc, N3,
       #append_entries_rpc{term = 5, leader_id = N1,
                           prev_log_index = 1,
                           prev_log_term = 1,
                           leader_commit = 1,
                           entries = [{2, 3, {'$usr', _, <<"hi2">>, _}},
                                      {3, 5, {'$usr', _, <<"hi3">>, _}}]}
      }]} = ra_server:handle_leader(pipeline_rpcs, State1),

    % ra_join translates into cluster update
    {leader, #{cluster := #{N2 := #{next_index := 5,
                                    match_index := 3,
                                    voter_status := #{membership := voter,
                                                      uid := <<"uid">>}}},
               cluster_change_permitted := false,
               commit_index := 1,
               last_applied := 1,
               machine_state := <<"hi1">>} = State3,
     [{send_rpc, N3,
       #append_entries_rpc{term = 5, leader_id = N1,
                           prev_log_index = 3,
                           prev_log_term = 5,
                           leader_commit = 1,
                           entries = [{4, 5, {'$ra_cluster_change', _,
                                              #{N2 := #{voter_status := #{membership := voter,
                                                                          uid := <<"uid">>}}},
                                              _}}]}},
      {send_rpc, N2,
       #append_entries_rpc{term = 5, leader_id = N1,
                           prev_log_index = 3,
                           prev_log_term = 5,
                           leader_commit = 1,
                           entries = [{4, 5, {'$ra_cluster_change', _,
                                              #{N2 := #{voter_status := #{membership := voter,
                                                                          uid := <<"uid">>}}},
                                              _}}]}} |
      _]} = ra_server:handle_leader(RaJoin, State2),

    Ack2 = #append_entries_reply{term = 5, success = true,
                                 next_index = 5,
                                 last_index = 4, last_term = 5},

    % voter ack, raises commit_index
    {leader, #{cluster := #{N2 := #{next_index := 5,
                                    match_index := 4}},
               commit_index := 3,
               last_applied := 3,
               machine_state := <<"hi3">>},
     [{next_event, info, pipeline_rpcs},
      {aux, eval}]} = ra_server:handle_leader({N2, Ack2}, State3),
    ok.

follower_aer_dupe(_Config) ->
    N1 = ?N1,
    N2 = ?N2,

    % AER with index [1], commit = 0, commit_index = 0
    Init = empty_state(3, n1),
    AER1 = #append_entries_rpc{term = 1, leader_id = N2, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 1,
                               entries = [entry(1, 1, one),
                                          entry(2, 1, two),
                                          entry(3, 1, three)]},
    {follower, #{leader_id := N2, current_term := 1,
                 commit_index := 1, last_applied := 1} = State1, _} =
        ra_server:handle_follower(AER1, Init),

    %% a resend that doesn to fully cover the previous is issued (incorrectly)
    %% but it could happen
    AER2 = #append_entries_rpc{term = 1, leader_id = N2, prev_log_index = 1,
                               prev_log_term = 1, leader_commit = 1,
                               entries = [entry(2, 1, two)]},
    {follower, #{leader_id := N2, current_term := 1,
                 commit_index := 1, last_applied := 1} = _State2,
     [{cast, N2, {N1, AEReply}}]} =
        ra_server:handle_follower(AER2, State1),

    ?assertMatch(
       #append_entries_reply{success = true,
                             next_index = 3,
                             last_term = 1,
                             last_index = 2}, AEReply),

    ok.

follower_leader_change_before_written(_Config) ->
    N1 = ?N1,
    N2 = ?N2,
    N3 = ?N3,

    Init = empty_state(3, n3),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 1,
                               entries = [entry(1, 1, one),
                                          entry(2, 1, two)]},
    {follower, #{leader_id := N1, current_term := 1,
                 commit_index := 1, last_applied := 1} = State1, _} =
        ra_server:handle_follower(AER1, Init),

    %% leader change comes in before written notification, this overwrites
    %% index 2 in term 1
    AER2 = #append_entries_rpc{term = 2, leader_id = N2, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 1,
                               entries = [entry(2, 2, twos),
                                          entry(3, 2, three)]},
    {follower, #{leader_id := N2, current_term := 2,
                 commit_index := 1, last_applied := 1} = State2, _} =
        ra_server:handle_follower(AER2, State1),

    %% a written event for indexes 1 and 2 in term 1 should not result in a
    %% append entries reply confirming index 2 as we have not yet had a notification
    %% for that, it can however confirm index 1
    {follower, #{leader_id := N2, last_applied := 1} = State3,
     [{cast,
       N2,
       {N3, #append_entries_reply{success = true,
                                  term = 2,
                                  last_index = 1,
                                  last_term = 1}}}]} =
        ra_server:handle_follower(written_evt(1, {1, 2}), State2),
    {follower, #{leader_id := N2, last_applied := 1} = _State4,
     [{cast,
       N2,
       {N3, #append_entries_reply{success = true,
                                  term = 2,
                                  last_index = 3,
                                  last_term = 2}}}]} =
        ra_server:handle_follower(written_evt(2, {2, 3}), State3),
    ok.

append_entries_reply_success(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    Cluster = #{N1 => new_peer_with(#{next_index => 5, match_index => 4}),
                N2 => new_peer_with(#{next_index => 1, match_index => 0,
                                      commit_index_sent => 3}),
                N3 => new_peer_with(#{next_index => 2, match_index => 1})},
    State0 = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1,
                                              last_applied => 1,
                                              cluster => Cluster,
                                              machine_state => <<"hi1">>},
    Msg = {N2, #append_entries_reply{term = 5, success = true,
                                     next_index = 4,
                                     last_index = 3, last_term = 5}},
    % update match index
    {leader, #{cluster := #{N2 := #{next_index := 4,
                                    match_index := 3}},
               commit_index := 3,
               last_applied := 3,
               machine_state := <<"hi3">>} = State,
     [{next_event, info, pipeline_rpcs},
      {aux, eval}]} = ra_server:handle_leader(Msg, State0),

    {leader, #{cluster := #{N2 := #{next_index := 4,
                                    match_index := 3}},
               commit_index := 3,
               last_applied := 3,
               machine_state := <<"hi3">>},
     [{send_rpc, N3,
       #append_entries_rpc{term = 5, leader_id = N1,
                           prev_log_index = 1,
                           prev_log_term = 1,
                           leader_commit = 3,
                           entries = [{2, 3, {'$usr', _, <<"hi2">>, _}},
                                      {3, 5, {'$usr', _, <<"hi3">>, _}}]}
      }]} = ra_server:handle_leader(pipeline_rpcs, State),

    Msg1 = {N2, #append_entries_reply{term = 7, success = true,
                                      next_index = 4,
                                      last_index = 3, last_term = 5}},
    {leader, #{cluster := #{N2 := #{next_index := 4,
                                    match_index := 3}},
               commit_index := 1,
               last_applied := 1,
               current_term := 7,
               machine_state := <<"hi1">>}, _} =
        ra_server:handle_leader(Msg1, State0#{current_term := 7}),
    ok.

append_entries_reply_success_even_quorum(_Config) ->
    N2 = ?N2,
    %% base_state has entries 1-3 replicated to, and applied by, all members
    Base = base_state(4, ?FUNCTION_NAME),
    State0 = enable_flexible_quorum(Base),
    State1 = leader_append_hi4(State0),
    %% the leader alone is never a quorum
    #{commit_index := 3,
      last_applied := 3,
      machine_state := <<"hi3">>} = State1,

    %% flexible quorum is disabled by default, classic majority required
    {leader, State2, _} =
        ra_server:handle_leader(ack_hi4(N2), leader_append_hi4(Base)),
    #{cluster := #{N2 := #{next_index := 5, match_index := 4}},
      commit_index := 3,
      last_applied := 3,
      machine_state := <<"hi3">>} = State2,

    %% cluster_change_permitted = false blocks flexible quorum,
    %% classic majority required
    {leader, State3, _} =
        ra_server:handle_leader(ack_hi4(N2),
                                State1#{cluster_change_permitted => false}),
    #{cluster := #{N2 := #{next_index := 5, match_index := 4}},
      commit_index := 3,
      last_applied := 3,
      machine_state := <<"hi3">>} = State3,

    %% 4 voters (even): flexible commit quorum is N/2, so leader + one ack
    %% commits, and the entry is applied
    {leader, State4, _} = ra_server:handle_leader(ack_hi4(N2), State1),
    #{cluster := #{N2 := #{next_index := 5, match_index := 4}},
      commit_index := 4,
      last_applied := 4,
      machine_state := <<"hi4">>} = State4,
    ok.

append_entries_reply_success_even_quorum_6(_Config) ->
    N2 = ?N2, N3 = ?N3,
    State0 = leader_append_hi4(
               enable_flexible_quorum(base_state(6, ?FUNCTION_NAME))),
    %% 6 voters: flexible commit quorum is 3, leader + one ack is not enough
    {leader, State1, _} = ra_server:handle_leader(ack_hi4(N2), State0),
    #{commit_index := 3,
      machine_state := <<"hi3">>} = State1,
    %% leader + two acks commits
    {leader, State2, _} = ra_server:handle_leader(ack_hi4(N3), State1),
    #{commit_index := 4,
      machine_state := <<"hi4">>} = State2,
    ok.

append_entries_reply_success_even_quorum_non_voter(_Config) ->
    N2 = ?N2, N5 = ?N5,
    %% 4 voters and 1 non-voter, N is 4 so the flexible commit quorum is 2
    NonVoter = #{membership => non_voter, uid => <<"n5">>},
    State0 = maps:update_with(
               cluster,
               fun (C) ->
                       C#{N5 => new_peer_with(#{next_index => 4,
                                                match_index => 3,
                                                voter_status => NonVoter})}
               end, enable_flexible_quorum(base_state(4, ?FUNCTION_NAME))),
    State1 = leader_append_hi4(State0),
    %% an ack from the non-voter does not count towards the quorum
    {leader, State2, _} = ra_server:handle_leader(ack_hi4(N5), State1),
    #{cluster := #{N5 := #{match_index := 4}},
      commit_index := 3,
      machine_state := <<"hi3">>} = State2,
    %% leader + one voter ack commits
    {leader, State3, _} = ra_server:handle_leader(ack_hi4(N2), State2),
    #{commit_index := 4,
      machine_state := <<"hi4">>} = State3,
    ok.

append_entries_reply_success_even_quorum_new_leader(_Config) ->
    N2 = ?N2,
    State0 = enable_flexible_quorum(base_state(4, ?FUNCTION_NAME)),
    %% a newly elected leader has not yet committed an entry in its own term
    %% so cluster_change_permitted is false and the classic majority is used
    {#{cluster_change_permitted := false} = State1, _} =
        ra_server:handle_state_enter(leader, candidate, State0),
    {leader, State2, _} =
        ra_server:handle_leader(ack_hi4(N2), leader_append_hi4(State1)),
    #{commit_index := 3,
      machine_state := <<"hi3">>} = State2,
    %% returning to leader from await_condition (e.g. after a timed out
    %% leadership transfer) is the same term so cluster_change_permitted, and
    %% thus the flexible quorum, is retained
    {#{cluster_change_permitted := true} = State3, _} =
        ra_server:handle_state_enter(leader, await_condition, State0),
    {leader, State4, _} =
        ra_server:handle_leader(ack_hi4(N2), leader_append_hi4(State3)),
    #{commit_index := 4,
      machine_state := <<"hi4">>} = State4,
    ok.

append_entries_reply_success_even_quorum_removed_leader(_Config) ->
    N1 = ?N1, N2 = ?N2,
    %% the leader has removed itself from a 4 member cluster and the
    %% cluster change has been committed so the voters are now n2, n3 and n4
    State0 = maps:update_with(cluster, fun (C) -> maps:remove(N1, C) end,
                              enable_flexible_quorum(
                                base_state(4, ?FUNCTION_NAME))),
    State1 = leader_append_hi4(State0),
    %% only one of the three voters has entry 4 so it must not be committed
    %% even though the leader counts its own index
    {_, State2, _} = ra_server:handle_leader(ack_hi4(N2), State1),
    #{cluster := #{N2 := #{next_index := 5, match_index := 4}},
      commit_index := 3,
      last_applied := 3,
      machine_state := <<"hi3">>} = State2,
    ok.

append_entries_reply_success_even_quorum_uncommitted_cluster_change(_Config) ->
    N2 = ?N2,
    %% even if cluster_change_permitted is true while a cluster change is
    %% still uncommitted, the explicit check that the latest cluster change is
    %% committed must prevent the flexible quorum from being used. Pretend
    %% that entry 4 is such a cluster change: it must not be committed by the
    %% flexible quorum
    State0 = (enable_flexible_quorum(base_state(4, ?FUNCTION_NAME)))#{
               cluster_index_term => {4, 5}},
    State1 = leader_append_hi4(State0),
    {leader, State2, _} = ra_server:handle_leader(ack_hi4(N2), State1),
    #{cluster_change_permitted := true,
      commit_index := 3,
      machine_state := <<"hi3">>} = State2,
    ok.

append_entries_reply_success_even_quorum_commit_index_does_not_regress(_Config) ->
    N2 = ?N2, N5 = ?N5,
    State0 = leader_append_hi4(
               enable_flexible_quorum(base_state(4, ?FUNCTION_NAME))),
    %% match indexes [4, 4, 3, 3]: the flexible quorum commits entry 4
    {leader, State1, _} = ra_server:handle_leader(ack_hi4(N2), State0),
    #{commit_index := 4,
      last_applied := 4} = State1,
    %% adding a non-voter disables the flexible quorum (cluster change in
    %% flight) without changing the voters
    {leader, #{cluster_change_permitted := false} = State2, _} =
        ra_server:handle_leader({command, {'$ra_join', meta(),
                                           #{id => N5,
                                             membership => non_voter,
                                             uid => <<"n5">>},
                                           await_consensus}}, State1),
    %% once the leader has persisted the cluster change the match indexes
    %% are [5, 4, 3, 3] and the classic quorum selects entry 3, which is in
    %% the current term: the commit index must not go backwards
    {leader, State3, _} =
        ra_server:handle_leader(written_evt(5, {5, 5}), State2),
    #{commit_index := 4,
      last_applied := 4,
      machine_state := <<"hi4">>} = State3,
    ok.

%% the leader appends and persists entry 4 so only it has that entry
leader_append_hi4(State0) ->
    {leader, State1, _} = ra_server:handle_leader(usr_cmd(<<"hi4">>), State0),
    {leader, State, _} = ra_server:handle_leader(written_evt(5, {4, 4}), State1),
    State.

ack_hi4(PeerId) ->
    {PeerId, #append_entries_reply{success = true, term = 5,
                                   next_index = 5, last_term = 5,
                                   last_index = 4}}.

enable_flexible_quorum(#{cfg := Cfg} = State) ->
    State#{cfg => Cfg#cfg{flexible_quorum = true}}.

append_entries_reply_no_success(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    % decrement next_index for peer if success = false
    Cluster = #{N1 => new_peer(),
                N2 => new_peer_with(#{next_index => 3, match_index => 0}),
                N3 => new_peer_with(#{next_index => 2, match_index => 1,
                                      commit_index_sent => 1})},
    State = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1,
                             last_applied => 1,
                             cluster => Cluster,
                             machine_state => <<"hi1">>},
    % n2 has only seen index 1
    Msg = {N2, #append_entries_reply{term = 5, success = false, next_index = 2,
                                     last_index = 1, last_term = 1}},
    % new peers state is updated
    {leader, #{cluster := #{N2 := #{next_index := 4, match_index := 1}},
               commit_index := 1,
               last_applied := 1,
               machine_state := <<"hi1">>},
     [{send_rpc, N3,
       #append_entries_rpc{term = 5, leader_id = N1,
                           prev_log_index = 1,
                           prev_log_term = 1,
                           leader_commit = 1,
                           entries = [{2, 3, {'$usr', _, <<"hi2">>, _}},
                                      {3, 5, {'$usr', _, <<"hi3">>, _}}]}},
        {send_rpc, N2, _}
      ]} = ra_server:handle_leader(Msg, State),
    ok.

append_entries_reply_no_success_from_unknown_peer(_Config) ->
    N1 = ?N1, N2 = ?N2,
    Cluster = #{N1 => new_peer()},
    State = (base_state(3, ?FUNCTION_NAME))#{commit_index => 1,
                             last_applied => 1,
                             cluster => Cluster,
                             machine_state => <<"hi1">>},
    % n2 is an unknown peer
    Msg = {N2, #append_entries_reply{term = 5, success = false, next_index = 2,
                                     last_index = 1, last_term = 1}},
    % The reply from n2 is ignored
    {leader, State, []} = ra_server:handle_leader(Msg, State),

    ok.

follower_request_vote(_Config) ->
    N2 = ?N2, N3 = ?N3,
    State = base_state(3, ?FUNCTION_NAME),
    Msg = #request_vote_rpc{candidate_id = ?N2, term = 6, last_log_index = 3,
                            last_log_term = 5},
    % success
    {follower, #{voted_for := N2, current_term := 6} = State1,
     [{reply, #request_vote_result{term = 6, vote_granted = true}}]} =
    ra_server:handle_follower(Msg, State),

    % we can vote again for the same candidate and term
    {follower, #{voted_for := N2, current_term := 6},
     [{reply, #request_vote_result{term = 6, vote_granted = true}}]} =
    ra_server:handle_follower(Msg, State1),

    % but not for a different candidate
    {follower, #{voted_for := N2, current_term := 6},
     [{reply, #request_vote_result{term = 6, vote_granted = false}}]} =
    ra_server:handle_follower(Msg#request_vote_rpc{candidate_id = N3}, State1),

    % fail due to lower term
    {follower, #{current_term := 5},
     [{reply, #request_vote_result{term = 5, vote_granted = false}}]} =
    ra_server:handle_follower(Msg#request_vote_rpc{term = 4}, State),

     % Raft determines which of two logs is more up-to-date by comparing the
     % index and term of the last entries in the logs. If the logs have last
     % entries with different terms, then the log with the later term is more
     % up-to-date. If the logs end with the same term, then whichever log is
     % longer is more up-to-date. (§5.4.1)

     % reject when candidate last log entry has a lower term
     % still update current term if incoming is higher
    {follower, #{current_term := 6},
     [{reply, #request_vote_result{term = 6, vote_granted = false}}]} =
    ra_server:handle_follower(Msg#request_vote_rpc{last_log_term = 4},
                            State),

    % grant vote when candidate last log entry has same term but is longer
    {follower, #{current_term := 6},
     [{reply, #request_vote_result{term = 6, vote_granted = true}}]} =
    ra_server:handle_follower(Msg#request_vote_rpc{last_log_index = 4},
                            State),

    % non-voters ignore request_vote_rpc
    NVState = State#{membership => promotable},
    {follower, NVState, []} = ra_server:handle_follower(Msg, NVState),

     ok.

follower_pre_vote(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    Term = 5,
    Token = make_ref(),
    Msg = #pre_vote_rpc{candidate_id = ?N2, term = Term, last_log_index = 3,
                        machine_version = 0,
                        token = Token, last_log_term = 5},
    % success
    {follower, #{current_term := Term},
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}}]} =
        ra_server:handle_follower(Msg, State),

    % disallow pre votes from higher protocol version
    ?assertMatch(
       {follower, _,
        [{reply, #pre_vote_result{term = Term, token = Token,
                                  vote_granted = false}}]},
       ra_server:handle_follower(Msg#pre_vote_rpc{version = ?RA_PROTO_VERSION + 1},
                                 State)),

    % but still allow from a lower protocol version
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}}]} =
    ra_server:handle_follower(Msg#pre_vote_rpc{version = ?RA_PROTO_VERSION - 1},
                              State),

    % disallow pre votes from a machine version version higher than both
    % our local and effective machine version
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = false}} | _]} =
        ra_server:handle_follower(Msg#pre_vote_rpc{machine_version = 99},
                                  State),

    Cfg = maps:get(cfg, State),

    % allow votes from a higher machine version when the effective machine
    % version of is the same, but the local machine version is lower
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}} | _]} =
        ra_server:handle_follower(Msg#pre_vote_rpc{machine_version = 1},
                                  State#{cfg => Cfg#cfg{effective_machine_version = 1,
                                                        machine_version = 0}}),

    % disallow votes from a lower machine version when the effective machine
    % version is higher
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = false}} | _]} =
        ra_server:handle_follower(Msg#pre_vote_rpc{machine_version = 0},
                                  State#{cfg => Cfg#cfg{effective_machine_version = 1,
                                                        machine_version = 1}}),

    %% disallow pre votes for any version in between local and effective
    %% when effective is higher
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = false}} | _]} =
        ra_server:handle_follower(Msg#pre_vote_rpc{machine_version = 2},
                                  State#{cfg => Cfg#cfg{effective_machine_version = 3,
                                                        machine_version = 2}}),

    %% allow pre votes for any version higher than the effective and lower
    %% than local when effective is lower than local
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}} | _]} =
        ra_server:handle_follower(Msg#pre_vote_rpc{machine_version = 2},
                                  State#{cfg => Cfg#cfg{effective_machine_version = 1,
                                                        machine_version = 3}}),

    % allow votes from a lower machine version when the effective machine
    % version is lower too
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}} | _]} =
        ra_server:handle_follower(Msg#pre_vote_rpc{machine_version = 0},
                                  State#{cfg => Cfg#cfg{effective_machine_version = 0,
                                                        machine_version = 1}}),

    % allow votes for the same machine version
    {follower, _,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}}]} =
        ra_server:handle_follower(Msg#pre_vote_rpc{machine_version = 2},
                                  State#{cfg => Cfg#cfg{machine_version = 2}}),

    % fail due to lower term
    % return failure and immediately enter pre_vote phase as there are
    {follower, #{current_term := 5},
     [{reply, #pre_vote_result{term = 5, token = Token,
                               vote_granted = false}}]} =
    ra_server:handle_follower(Msg#pre_vote_rpc{term = 4}, State),

    % when candidate last log entry has a lower term
    % the current server is a better candidate and thus
    % requests that an election timeout is started
    % pre-vote should update the receiver's term to the highest known
    {follower, #{current_term := 6},
     [start_election_timeout]} =
    ra_server:handle_follower(Msg#pre_vote_rpc{last_log_term = 4,
                                               term = 6},
                              State),

    % grant vote when candidate last log entry has same term but is longer
    {follower, #{current_term := 5},
     [{reply, #pre_vote_result{term = 5, token = Token,
                               vote_granted = true}}]} =
    ra_server:handle_follower(Msg#pre_vote_rpc{last_log_index = 4},
                              State),

    % non-voters ignore pre_vote_rpc
    NVState = State#{membership => promotable},
    {follower, NVState, []} = ra_server:handle_follower(Msg, NVState),

    ok.

pre_vote_does_not_set_voted_for(_Config) ->
    %% Per Raft thesis Section 9.6, a pre-vote grant must not set
    %% voted_for. Setting voted_for would block a subsequent real vote
    %% from a different candidate at the same term.
    N3 = ?N3,
    State0 = base_state(3, ?FUNCTION_NAME),
    Token = make_ref(),
    Term = 5,
    Msg = #pre_vote_rpc{candidate_id = ?N2, term = Term,
                        last_log_index = 3, last_log_term = 5,
                        machine_version = 0, token = Token},

    %% grant pre-vote to N2
    {follower, State1,
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}}]} =
        ra_server:handle_follower(Msg, State0),

    %% voted_for must not be set after pre-vote grant
    ?assertNot(maps:is_key(voted_for, State1)),

    %% a subsequent real vote from N3 must still succeed —
    %% the pre-vote grant to N2 must not block it
    RealVote = #request_vote_rpc{candidate_id = ?N3, term = Term,
                                 last_log_index = 3, last_log_term = 5},
    {follower, #{voted_for := N3},
     [{reply, #request_vote_result{term = Term,
                                   vote_granted = true}}]} =
        ra_server:handle_follower(RealVote, State1),

    ok.

pre_vote_receives_pre_vote(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    Term = 5,
    Token = make_ref(),
    Msg = #pre_vote_rpc{candidate_id = ?N2, term = Term, last_log_index = 3,
                        machine_version = 0,
                        token = Token, last_log_term = 5},
    % success - pre vote still returns other pre vote requests
    % else we could have a dead-lock with a two process cluster with
    % both peers in pre-vote state
    {pre_vote, #{current_term := Term},
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}}]} =
        ra_server:handle_pre_vote(Msg, State),
    ok.

await_condition_receives_pre_vote(_Config) ->
    State0 = (base_state(3, ?FUNCTION_NAME)),
    State = State0#{condition => #{predicate_fun => fun(_,S) -> {false, S} end}},

    Term = 5,
    Token = make_ref(),
    Msg = #pre_vote_rpc{candidate_id = ?N2, term = Term, last_log_index = 3,
                        machine_version = 0,
                        token = Token, last_log_term = 5},
    % success - pre vote still returns other pre vote requests
    % else we could have a dead-lock with a two process cluster with
    % both peers in pre-vote state
    {await_condition, #{current_term := Term},
     [{reply, #pre_vote_result{term = Term, token = Token,
                               vote_granted = true}}]} =
        ra_server:handle_await_condition(Msg, State),
    ok.

request_vote_rpc_with_lower_term(_Config) ->
    N1 = ?N1,
    State = (base_state(3, ?FUNCTION_NAME))#{current_term => 6,
                             voted_for => N1},
    Msg = #request_vote_rpc{candidate_id = ?N2, term = 5, last_log_index = 3,
                            last_log_term = 5},
    % term is lower than candidate term
    {candidate, #{voted_for := N1, current_term := 6},
     [{reply, #request_vote_result{term = 6, vote_granted = false}}]} =
         ra_server:handle_candidate(Msg, State),
    % term is lower than candidate term
    {leader, #{current_term := 6},
     [{reply, #request_vote_result{term = 6, vote_granted = false}}]} =
         ra_server:handle_leader(Msg, State).

leader_does_not_abdicate_to_unknown_peer(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    Unk = {unknown_peer, node()},
    Vote = #request_vote_rpc{candidate_id = Unk,
                             term = 6,
                             last_log_index = 3,
                             last_log_term = 5},
    {leader, State, []} = ra_server:handle_leader(Vote, State),

    AEReply = {Unk, #append_entries_reply{term = 6,
                                          success = false,
                                          next_index = 4,
                                          last_index = 3,
                                          last_term = 5}},
    {leader, State, []} = ra_server:handle_leader(AEReply , State),
    IRS = #install_snapshot_result{term = 6, last_index = 0, last_term = 0},
    {leader, State, []} = ra_server:handle_leader({Unk, IRS}, State),
    ok.


leader_replies_to_append_entries_rpc_with_lower_term(_Config) ->
    N3 = ?N3,
    State = #{cfg := #cfg{id = Id},
              current_term := CTerm} = base_state(3, ?FUNCTION_NAME),
    AERpc = #append_entries_rpc{term = CTerm - 1,
                                leader_id = N3,
                                prev_log_index = 3,
                                prev_log_term = 5,
                                leader_commit = 3},
    ?assertMatch(
       {leader, _,
        [{cast, N3,
          {Id, #append_entries_reply{term = CTerm, success = false}}}]},
       ra_server:handle_leader(AERpc, State)),

    ok.

higher_term_detected(_Config) ->
    N2 = ?N2, N3 = ?N3,
    % Any message received with a higher term should result in the
    % server reverting to follower state
    State = #{log := Log} = base_state(3, ?FUNCTION_NAME),
    IncomingTerm = 6,
    AEReply = {N2, #append_entries_reply{term = IncomingTerm, success = false,
                                         next_index = 4,
                                         last_index = 3, last_term = 5}},
    Log1 = ra_log_memory:write_meta_f(current_term, IncomingTerm, Log),
    _ = ra_log_memory:write_meta_f(voted_for, undefined, Log1),
    {follower, #{current_term := IncomingTerm, leader_id := undefined}, []} =
        ra_server:handle_leader(AEReply, State),
    {follower, #{current_term := IncomingTerm}, []} =
        ra_server:handle_follower(AEReply, State),
    {follower, #{current_term := IncomingTerm}, []}
        = ra_server:handle_candidate(AEReply, State),

    AERpc = #append_entries_rpc{term = IncomingTerm, leader_id = N3,
                                prev_log_index = 3, prev_log_term = 5,
                                leader_commit = 3},
    {follower, #{current_term := IncomingTerm, leader_id := undefined},
     [{next_event, AERpc}]} = ra_server:handle_leader(AERpc, State),
    {follower, #{current_term := IncomingTerm},
     [{next_event, AERpc}]} = ra_server:handle_candidate(AERpc, State),
    % follower will handle this properly and is tested elsewhere

    Vote = #request_vote_rpc{candidate_id = ?N2, term = 6, last_log_index = 3,
                             last_log_term = 5},
    {follower, #{current_term := IncomingTerm,
                 leader_id := undefined,
                 log := ExpectLog},
     [{next_event, Vote}]} = ra_server:handle_leader(Vote, State),
    {follower, #{current_term := IncomingTerm,
                 log := ExpectLog},
     [{next_event, Vote}]} = ra_server:handle_candidate(Vote, State),

    IRS = #install_snapshot_result{term = IncomingTerm,
                                   last_term = 0,
                                   last_index = 0},
    {follower, #{current_term := IncomingTerm, leader_id := undefined},
     _} = ra_server:handle_leader({N2, IRS}, State),
    ok.

leader_noop_operation_enables_cluster_change(_Config) ->
    N2 = ?N2,
    State00 = (base_state(3, ?FUNCTION_NAME))#{cluster_change_permitted => false},
    {leader, #{cluster_change_permitted := false} = State0, _Effects} =
        ra_server:handle_leader({command, {noop, meta(), 0}}, State00),
    {leader, State, _} = ra_server:handle_leader(written_evt(5, {4, 4}), State0),
    AEReply = {N2, #append_entries_reply{term = 5, success = true,
                                         next_index = 5,
                                         last_index = 4, last_term = 5}},
    % noop consensus
    {leader, #{cluster_change_permitted := true}, _} =
        ra_server:handle_leader(AEReply, State),
    ok.

leader_noop_increments_machine_version(_Config) ->
    N2 = ?N2,
    Mod = ?FUNCTION_NAME,
    MacVer = 2,
    OldMacVer = 1,
    Base = base_state(3, ?FUNCTION_NAME),
    Cfg = maps:get(cfg, Base),
    State00 = Base#{cluster_change_permitted => false,
                    cfg => Cfg#cfg{machine_version = MacVer,
                                   effective_machine_version = OldMacVer}},
    ModV2 = leader_noop_increments_machine_version_v2,
    meck:new(ModV2, [non_strict]),
    meck:expect(Mod, version, fun () -> MacVer end),
    meck:expect(Mod, which_module, fun (1) -> Mod;
                                       (2) -> ModV2
                                   end),
    {leader, #{cfg := #cfg{effective_machine_version = OldMacVer,
                           effective_machine_module = Mod}} = State0,
     _Effects} = ra_server:handle_leader({command, {noop, meta(), MacVer}},
                                         State00),
    %% new machine version is applied
    {leader, State1, _} =
        ra_server:handle_leader(written_evt(5, {4, 4}), State0),

    meck:expect(ModV2, apply,
                fun (_, {machine_version, 1, 2}, State) ->
                        {State, ok};
                    (_, Cmd, _) ->
                        {Cmd, ok}
                end),

    %% AER reply confirms consensus of noop operation
    AEReply = {N2, #append_entries_reply{term = 5, success = true,
                                         next_index = 5,
                                         last_index = 4, last_term = 5}},
    % noop consensus
    {leader, #{cfg := #cfg{effective_machine_version = MacVer,
                           effective_machine_module = ModV2}}, _} =
        ra_server:handle_leader(AEReply, State1),

    ?assert(meck:called(ModV2, apply, ['_', {machine_version, 1, 2}, '_'])),
    ok.

follower_machine_version(_Config) ->
    MacVer = 1,
    %
    State00 = base_state(3, ?FUNCTION_NAME),
    %% follower with lower machine version is advised of higher machine version
    Aer = #append_entries_rpc{entries = [{4, 5, {noop, meta(), MacVer}},
                                         {5, 5, usr(new_state)}],
                              term = 5, leader_id = ?N1,
                              prev_log_index = 3,
                              prev_log_term = 5,
                              leader_commit = 5},
    {follower, #{cfg := #cfg{machine_version = 0,
                             effective_machine_version = 1},
                 last_applied := 3,
                 commit_index := 5} = State0, _} =
        ra_server:handle_follower(Aer, State00),
    %% new effective machine version is detected that is lower than available
    %% machine version
    %% last_applied is not updated we simply "peek" at the noop command to
    %% learn the next machine version to update it
    {follower, #{cfg := #cfg{machine_version = 0,
                             effective_machine_version = 1},
                 last_applied := 3,
                 commit_index := 5,
                 log := _Log} = _State1, _Effects} =
    ra_server:handle_follower(written_evt(5, {4, 5}), State0),
    ok.

follower_install_snapshot_machine_version(_Config) ->
    %% follower receives a snapshot with a higher machine version that it's current
    %% effective machine version, in this case the follower will never receive
    %% the noop command for the machine version bump and thus it needs to be
    %% updated here
    MacMod1 = follower_install_snapshot_machine_version_1,
    MacVer = 1,
    mock_machine(MacMod1),

    #{cfg := Cfg} = State000 = base_state(3, ?FUNCTION_NAME),
    %% patch up machine version so that the follower "understands" machine version 1
    State00 = State000#{cfg => Cfg#cfg{machine_version = 1}},
    meck:expect(?FUNCTION_NAME, which_module,
                fun (0) ->
                        ?FUNCTION_NAME;
                    (1) ->
                        MacMod1
                end),
    %% follower with lower machine version is advised of higher machine version
    %% by install snapshot rpc
    SnapMeta = #{index => 4,
                 term => 5,
                 cluster => #{?N1 => #{}, ?N2 => #{}, ?N3 => #{}},
                 machine_version => MacVer},
    SnapData = <<"hi4_v2">>,

    ISR = #install_snapshot_rpc{term = 5, leader_id = ?N1,
                                meta = SnapMeta,
                                chunk_state = {1, last},
                                data = SnapData},
    {receive_snapshot, #{cfg := #cfg{effective_machine_version = 0},
                         last_applied := 3,
                         commit_index := _} = State0,
     _Effects0} = ra_server:handle_follower(ISR, State00),

    meck:expect(ra_log, recover_snapshot, fun (_) -> {SnapMeta, SnapData} end),
    meck:expect(ra_snapshot, accepting, fun (_) -> {4, 3} end),
    meck:expect(ra_snapshot, complete_accept,
                fun (_, _, _, S) ->
                        {S, SnapData, [], []}
                end),
    {follower, #{cfg := #cfg{machine_version = _,%% this gets populated on init only
                             machine_versions = [{4, 1}, {0,0}],
                             effective_machine_module = MacMod1,
                             effective_machine_version = 1},
                 last_applied := 4,
                 persisted_last_applied := 4,
                 cluster_index_term := {4, 5},
                 machine_state := SnapData, %% old machine state
                 commit_index := 4},
     _} = ra_server:handle_receive_snapshot(ISR, State0),
    ok.

recovery_checkpoint_reinitialises_aux_state(_Config) ->
    %% aux_state is transient: it is only ever initialised once, by
    %% ra_server:init/2, using the machine version found in the *regular*
    %% snapshot - before recovery checkpoint recovery has had a chance to
    %% run. If a recovery checkpoint is then used to skip log replay and
    %% jump straight to a higher machine version, the effective machine
    %% module changes but aux_state must not be carried over unconverted
    %% from the old module - it needs to be re-initialised for the new
    %% module.
    Mod = ?FUNCTION_NAME,
    ModV2 = recovery_checkpoint_reinitialises_aux_state_v2,
    #{cfg := Cfg0} = State000 = base_state(3, Mod),
    meck:new(ModV2, [non_strict]),
    meck:expect(Mod, which_module, fun (1) -> Mod;
                                       (2) -> ModV2
                                   end),
    meck:expect(Mod, init_aux, fun (_Name) -> stale_v1_aux_state end),
    meck:expect(ModV2, init_aux, fun (_Name) -> fresh_v2_aux_state end),

    State00 = State000#{cfg => Cfg0#cfg{machine_version = 2,
                                        effective_machine_version = 1,
                                        effective_machine_module = Mod,
                                        machine_versions = [{0, 1}]},
                        commit_index => 5,
                        %% simulate the (now stale) aux state ra_server:init/2
                        %% set for the older machine version found in the
                        %% regular snapshot
                        aux_state => stale_v1_aux_state},

    RCMeta = #{index => 5,
              term => 5,
              cluster => #{},
              machine_version => 2},
    meck:expect(ra_snapshot, recovery_checkpoint, fun (_) -> {5, 5} end),
    meck:expect(ra_snapshot, recover_recovery_checkpoint,
                fun (_) -> {ok, RCMeta, recovered_machine_state} end),

    #{cfg := #cfg{effective_machine_version = 2,
                  effective_machine_module = ModV2},
      machine_state := recovered_machine_state,
      aux_state := fresh_v2_aux_state} = ra_server:recover(State00),
    ok.

recovery_checkpoint_reinitialises_aux_state_same_version(_Config) ->
    %% even when the recovery checkpoint's machine version matches the
    %% current effective version, aux_state is still re-initialised: it
    %% is transient, never part of a snapshot/checkpoint, and was
    %% initialised prior to (and thus without knowledge of) whatever log
    %% entries the recovery checkpoint allows us to skip.
    Mod = ?FUNCTION_NAME,
    #{cfg := Cfg0} = State000 = base_state(3, Mod),
    meck:expect(Mod, which_module, fun (1) -> Mod end),
    meck:expect(Mod, init_aux, fun (_Name) -> fresh_aux_state end),

    State00 = State000#{cfg => Cfg0#cfg{machine_version = 1,
                                        effective_machine_version = 1,
                                        effective_machine_module = Mod,
                                        machine_versions = [{0, 1}]},
                        commit_index => 5,
                        aux_state => stale_aux_state},

    RCMeta = #{index => 5,
              term => 5,
              cluster => #{},
              machine_version => 1},
    meck:expect(ra_snapshot, recovery_checkpoint, fun (_) -> {5, 5} end),
    meck:expect(ra_snapshot, recover_recovery_checkpoint,
                fun (_) -> {ok, RCMeta, recovered_machine_state} end),

    #{cfg := #cfg{effective_machine_version = 1,
                  effective_machine_module = Mod},
      machine_state := recovered_machine_state,
      aux_state := fresh_aux_state} = ra_server:recover(State00),
    ok.

leader_noop_does_not_permit_cluster_change_in_flight(_Config) ->
    N2 = ?N2, N3 = ?N3, N4 = ?N4, N5 = ?N5,
    State0 = base_state(3, ?FUNCTION_NAME),
    %% a mid-term noop (e.g. for a machine upgrade) is appended at index 4
    {leader, #{cluster_change_permitted := true,
               log := Log1} = State1, _} =
        ra_server:handle_leader({command, {noop, meta(), 0}}, State0),
    {4, 5} = ra_log:last_index_term(Log1),
    %% followed by a cluster change at index 5
    {leader, #{cluster_change_permitted := false,
               cluster_index_term := {5, 5},
               log := Log2} = State2, _} =
        ra_server:handle_leader({command, {'$ra_join', meta(),
                                           N4, await_consensus}}, State1),
    {5, 5} = ra_log:last_index_term(Log2),
    {leader, State3, _} =
        ra_server:handle_leader(written_evt(5, {4, 5}), State2),
    %% the noop, but not the cluster change, is committed and applied
    %% (the new cluster has 4 voters so the leader + 2 acks are needed)
    Ack4 = #append_entries_reply{success = true, term = 5, next_index = 5,
                                 last_term = 5, last_index = 4},
    {leader, State3b, _} = ra_server:handle_leader({N2, Ack4}, State3),
    {leader, State4, _} = ra_server:handle_leader({N3, Ack4}, State3b),
    %% applying the noop must not permit cluster changes as the cluster
    %% change at index 5 is still in flight
    #{commit_index := 4,
      last_applied := 4,
      cluster_change_permitted := false} = State4,
    {leader, #{cluster := Cluster4}, _} =
        ra_server:handle_leader({command, {'$ra_join', meta(),
                                           N5, await_consensus}}, State4),
    false = maps:is_key(N5, Cluster4),
    %% once the cluster change is committed cluster changes are permitted
    Ack5 = #append_entries_reply{success = true, term = 5, next_index = 6,
                                 last_term = 5, last_index = 5},
    {leader, State5, _} = ra_server:handle_leader({N2, Ack5}, State4),
    {leader, State6, _} = ra_server:handle_leader({N3, Ack5}, State5),
    #{commit_index := 5,
      last_applied := 5,
      cluster_change_permitted := true} = State6,
    ok.

leader_server_join(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},
    State0 = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},
    % raft servers should switch to the new configuration after log append
    % and further cluster changes should be disallowed
    {leader, #{cluster := #{N1 := _, N2 := _, N3 := _, N4 := _},
               cluster_change_permitted := false} = _State1, Effects} =
        ra_server:handle_leader({command, {'$ra_join', meta(),
                                           N4, await_consensus}}, State0),
    [
     {send_rpc, N4,
      #append_entries_rpc{entries =
                          [_, _, _, {4, 5, {'$ra_cluster_change', _,
                                            #{N1 := _, N2 := _,
                                              N3 := _, N4 := N4Peer},
                                            await_consensus}}]}},
     {send_rpc, N3,
      #append_entries_rpc{entries =
                          [{4, 5, {'$ra_cluster_change', _,
                                   #{N1 := _, N2 := _, N3 := _, N4 := N4Peer},
                                   await_consensus}}],
                          term = 5, leader_id = N1,
                          prev_log_index = 3,
                          prev_log_term = 5,
                          leader_commit = 3}},
     {send_rpc, N2,
      #append_entries_rpc{entries =
                          [{4, 5, {'$ra_cluster_change', _,
                                   #{N1 := _, N2 := _, N3 := _, N4 := N4Peer},
                                   await_consensus}}],
                          term = 5, leader_id = N1,
                          prev_log_index = 3,
                          prev_log_term = 5,
                          leader_commit = 3}}
     | _] = Effects,
    undefined = maps:get(membership, N4Peer, undefined),
    ok.

leader_server_join_nonvoter(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},
    #{log := Log} = State0 = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},
    % raft servers should switch to the new configuration after log append
    % and further cluster changes should be disallowed
    {leader, #{cluster := #{N1 := _, N2 := _, N3 := _, N4 := _},
               cluster_change_permitted := false} = _State1, Effects} =
        ra_server:handle_leader({command, {'$ra_join', meta(),
                                           #{id => N4, membership => promotable, uid => <<"uid">>}, await_consensus}}, State0),
    % new member should join as non-voter
    Status = #{membership => promotable, uid => <<"uid">>, target => ra_log:next_index(Log)},
    [
     {send_rpc, N4,
      #append_entries_rpc{entries =
                          [_, _, _, {4, 5, {'$ra_cluster_change', _,
                                            #{N1 := _, N2 := _,
                                              N3 := _, N4 := #{voter_status := Status}},
                                            await_consensus}}]}},
     {send_rpc, N3,
      #append_entries_rpc{entries =
                          [{4, 5, {'$ra_cluster_change', _,
                                   #{N1 := _, N2 := _, N3 := _, N4 := #{voter_status := Status}},
                                   await_consensus}}],
                          term = 5, leader_id = N1,
                          prev_log_index = 3,
                          prev_log_term = 5,
                          leader_commit = 3}},
     {send_rpc, N2,
      #append_entries_rpc{entries =
                          [{4, 5, {'$ra_cluster_change', _,
                                   #{N1 := _, N2 := _, N3 := _, N4 := #{voter_status := Status}},
                                   await_consensus}}],
                          term = 5, leader_id = N1,
                          prev_log_index = 3,
                          prev_log_term = 5,
                          leader_commit = 3}}
     | _] = Effects,
    ok.

leader_server_leave(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N4 => new_peer_with(#{next_index => 1, match_index => 0})},
    State = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},
    % raft servers should switch to the new configuration after log append
    {leader, #{cluster := #{N1 := _, N2 := _, N3 := _}},
     [{send_rpc, N3, RpcN3}, {send_rpc, N2, RpcN2} | _]} =
        ra_server:handle_leader({command, {'$ra_leave', meta(), ?N4, await_consensus}},
                                State),
    % the leaving server is no longer included
    #append_entries_rpc{term = 5, leader_id = N1,
                        prev_log_index = 3,
                        prev_log_term = 5,
                        leader_commit = 3,
                        entries = [{4, 5, {'$ra_cluster_change', _,
                                           #{N1 := _, N2 := _, N3 := _},
                                           await_consensus}}]} = RpcN3,
    #append_entries_rpc{term = 5, leader_id = N1,
                        prev_log_index = 3,
                        prev_log_term = 5,
                        leader_commit = 3,
                        entries = [{4, 5, {'$ra_cluster_change', _,
                                           #{N1 := _, N2 := _, N3 := _},
                                           await_consensus}}]} = RpcN2,
    ok.

leader_is_removed(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N4 => new_peer_with(#{next_index => 1, match_index => 0})},
    State = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},

    {leader, State1, _} =
        ra_server:handle_leader({command, {'$ra_leave', meta(), ?N1, await_consensus}},
                                State),
    {leader, State1b, _} =
        ra_server:handle_leader(written_evt(5, {4, 4}), State1),

    % replies coming in
    AEReply = #append_entries_reply{term = 5, success = true, next_index = 5,
                                    last_index = 4, last_term = 5},
    {leader, State2, _} = ra_server:handle_leader({N2, AEReply}, State1b),
    % after committing the new entry the leader steps down
    {stop, #{commit_index := 4}, _} = ra_server:handle_leader({N3, AEReply}, State2),
    ok.

leader_server_leave_unblocks_machine_upgrade(_Config) ->
    %% N4 hasn't reported a machine version yet (e.g. it is behind and has
    %% never replied to an `#info_rpc{}') and is the only thing capping the
    %% max supported machine version. Removing it should immediately
    %% propose upgrading to what N2 and N3 (and this node) already support,
    %% rather than waiting on a `#info_reply{}' that may never come again
    %% once the remaining peers are already at parity.
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    MacVer = 2,
    Base = base_state(3, ?FUNCTION_NAME),
    Cfg = maps:get(cfg, Base),
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3,
                                         machine_version => MacVer}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3,
                                         machine_version => MacVer}),
                   N4 => new_peer_with(#{next_index => 1, match_index => 0})},
    State = Base#{cluster => OldCluster,
                  cfg => Cfg#cfg{machine_version = MacVer}},

    {leader, _State1, Effects} =
        ra_server:handle_leader({command, {'$ra_leave', meta(), N4,
                                           await_consensus}}, State),
    ?assert(lists:any(fun ({next_event, cast, {command, {noop, _, V}}}) ->
                              V =:= MacVer;
                          (_) ->
                              false
                       end, Effects)),
    ok.

leader_server_leave_does_not_upgrade_if_other_peer_still_lagging(_Config) ->
    %% N2 is on an old machine version and stays in the cluster, so removing
    %% the unrelated N4 must not propose an upgrade the cluster still can't
    %% support.
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    MacVer = 2,
    Base = base_state(3, ?FUNCTION_NAME),
    Cfg = maps:get(cfg, Base),
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3,
                                         machine_version => 0}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3,
                                         machine_version => MacVer}),
                   N4 => new_peer_with(#{next_index => 1, match_index => 0})},
    State = Base#{cluster => OldCluster,
                  cfg => Cfg#cfg{machine_version = MacVer}},

    {leader, _State1, Effects} =
        ra_server:handle_leader({command, {'$ra_leave', meta(), N4,
                                           await_consensus}}, State),
    ?assertNot(lists:any(fun ({next_event, cast, {command, {noop, _, _}}}) ->
                                 true;
                             (_) ->
                                 false
                          end, Effects)),
    ok.

leader_server_join_does_not_upgrade_for_new_unknown_version_peer(_Config) ->
    %% The machine upgrade recheck runs on every cluster change, joins
    %% included. A newly joined member has no cached machine version yet,
    %% so it must cap the max supported version back down to the current
    %% effective version, even though the rest of the cluster is already
    %% capable of a higher one.
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    MacVer = 2,
    Base = base_state(3, ?FUNCTION_NAME),
    Cfg = maps:get(cfg, Base),
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3,
                                         machine_version => MacVer}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3,
                                         machine_version => MacVer})},
    State = Base#{cluster => OldCluster,
                  cfg => Cfg#cfg{machine_version = MacVer}},

    {leader, _State1, Effects} =
        ra_server:handle_leader({command, {'$ra_join', meta(), N4,
                                           await_consensus}}, State),
    ?assertNot(lists:any(fun ({next_event, cast, {command, {noop, _, _}}}) ->
                                 true;
                             (_) ->
                                 false
                          end, Effects)),
    ok.

follower_cluster_change(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},
    Base = base_state(3, ?FUNCTION_NAME),
    Cfg = maps:get(cfg, Base),
    State = Base#{cfg => Cfg#cfg{id = N2,
                                 uid = <<"n2">>,
                                 log_id = "n2"},
                  cluster => OldCluster},
    NewCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N4 => new_peer_with(#{next_index => 1})},
    JoinEntry = {4, 5, {'$ra_cluster_change', meta(), NewCluster, await_consensus}},
    AE = #append_entries_rpc{term = 5, leader_id = N1,
                             prev_log_index = 3,
                             prev_log_term = 5,
                             leader_commit = 3,
                             entries = [JoinEntry]},
    {follower, #{cluster := #{N1 := _, N2 := _,
                              N3 := _, N4 := _},
                 cluster_index_term := {4, 5}},
     [{cast, N1, {N2, #append_entries_reply{}}}]} =
        begin
            {follower, Int, _} = ra_server:handle_follower(AE, State),
            ra_server:handle_follower(written_evt(5, {4, 4}), Int)
        end,

    ok.

%% Test that a new leader overwriting an uncommitted cluster change entry
%% does not crash the follower with {badkey, previous_cluster}.
follower_cluster_change_overwrite(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},
    Base = base_state(3, ?FUNCTION_NAME),
    Cfg = maps:get(cfg, Base),
    State0 = Base#{cfg => Cfg#cfg{id = N2,
                                   uid = <<"n2">>,
                                   log_id = "n2"},
                   cluster => OldCluster},

    %% N1 (leader, term 5) sends AER with cluster change at index 4.
    NewCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N4 => new_peer_with(#{next_index => 1})},
    ClusterChangeEntry = {4, 5, {'$ra_cluster_change', meta(),
                                  NewCluster, await_consensus}},
    AER1 = #append_entries_rpc{term = 5, leader_id = N1,
                               prev_log_index = 3,
                               prev_log_term = 5,
                               leader_commit = 3,
                               entries = [ClusterChangeEntry]},
    {follower, State1, _} = ra_server:handle_follower(AER1, State0),
    {follower, State2, _} = ra_server:handle_follower(written_evt(5, {4, 4}), State1),

    %% Verify follower applied cluster change and stored previous_cluster.
    ?assertMatch(#{cluster_index_term := {4, 5}}, State2),
    ?assert(maps:is_key(previous_cluster, State2)),

    %% N3 becomes leader at term 6, overwrites index 4 with a regular entry.
    RegularEntry = {4, 6, usr(<<"overwrite">>)},
    AER2 = #append_entries_rpc{term = 6, leader_id = N3,
                               prev_log_index = 3,
                               prev_log_term = 5,
                               leader_commit = 3,
                               entries = [RegularEntry]},

    %% Before the fix this would crash with {badkey, previous_cluster}.
    {follower, State3, _} = ra_server:handle_follower(AER2, State2),

    %% Cluster change should be reverted.
    ?assertMatch(#{cluster_index_term := {0, 0}}, State3),
    ?assertNot(maps:is_key(N4, maps:get(cluster, State3))),
    ok.

written_evt(Term, Range) when is_tuple(Range) ->
    {ra_log_event, {written, Term, [Range]}}.

leader_applies_new_cluster(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},

    State = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},
    Command = {command, {'$ra_join', meta(), N4, await_consensus}},
    % cluster records index and term it was applied to determine whether it has
    % been applied
    {leader, #{cluster_index_term := {4, 5},
               cluster := #{N1 := _, N2 := _,
                            N3 := _, N4 := _} } = State1, _} =
        ra_server:handle_leader(Command, State),
    {leader, State2, _} =
        ra_server:handle_leader(written_evt(5, {4, 4}), State1),

    ?assert(not maps:get(cluster_change_permitted, State2)),
    % replies coming in
    AEReply = #append_entries_reply{term = 5, success = true,
                                    next_index = 5,
                                    last_index = 4, last_term = 5},
    % leader does not yet have consensus as will need at least 3 votes
    {leader, State3 = #{commit_index := 3,

                        cluster_change_permitted := false,
                        cluster_index_term := {4, 5},
                        cluster := #{N2 := #{next_index := 5,
                                             match_index := 4}}},
     _} = ra_server:handle_leader({N2, AEReply}, State2#{votes => 1}),

    % leader has consensus
    {leader, _State4 = #{commit_index := 4,
                         cluster_change_permitted := true,
                         cluster := #{N3 := #{next_index := 5,
                                              match_index := 4}}},
     _Effects} = ra_server:handle_leader({N3, AEReply}, State3),
     ok.

leader_applies_new_cluster_nonvoter(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},

    State = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},
    Command = {command, {'$ra_join', meta(), #{id => N4, membership => promotable, uid => <<"uid">>}, await_consensus}},
    % cluster records index and term it was applied to determine whether it has
    % been applied
    {leader, #{cluster_index_term := {4, 5},
               cluster := #{N1 := _, N2 := _,
                            N3 := _, N4 := #{voter_status := #{membership := promotable,
                                                               uid := <<"uid">>}}}} = State1, _} =
        ra_server:handle_leader(Command, State),
    {leader, State2, _} =
        ra_server:handle_leader(written_evt(5, {4, 4}), State1),

    ?assert(not maps:get(cluster_change_permitted, State2)),

    % replies coming in
    AEReply = #append_entries_reply{term = 5, success = true,
                                    next_index = 5,
                                    last_index = 4, last_term = 5},
   % new peer doesn't count until it reaches its matching target, leader needs only 2 votes
   {leader, _State3 = #{commit_index := 4,
                        cluster_change_permitted := true,
                        cluster := #{N2 := #{next_index := 5,
                                             match_index := 4}}},
     _} = ra_server:handle_leader({N2, AEReply}, State2#{votes => 1}),
    ok.

leader_appends_cluster_change_then_steps_before_applying_it(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},

    State = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},
    Command = {command, {'$ra_join', meta(), N4, await_consensus}},
    % cluster records index and term it was applied to determine whether it has
    % been applied
    {leader, #{cluster_index_term := {4, 5},
               cluster := #{N1 := _, N2 := _,
                            N3 := _, N4 := _}} = State1, _} =
    ra_server:handle_leader(Command, State),

    % leader has committed the entry but n2 and n3 have not yet seen it and
    % n2 has been elected leader and is replicating a different entry for
    % index 4 with a higher term
    AE = #append_entries_rpc{entries = [{4, 6, {noop, meta(), 1}}],
                             leader_id = N2,
                             term = 6,
                             prev_log_index = 3,
                             prev_log_term = 5,
                             leader_commit = 3},
    {follower, #{cluster := Cluster}, _} =
        ra_server:handle_follower(AE, State1),
    % assert n1 has switched back to the old cluster config
    #{N1 := _, N2 := _, N3 := _} = Cluster,
    3 = maps:size(Cluster),
    ok.

follower_cluster_change_overwrite_updates_membership(_Config) ->
    %% Verify that pre_append_log_follower updates `membership` when
    %% overwriting a cluster change entry, both when the overwriting entry
    %% is itself a cluster change and when it triggers a revert.
    N1 = ?N1, N2 = ?N2, N3 = ?N3, N4 = ?N4,
    OldCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},

    State0 = (base_state(3, ?FUNCTION_NAME))#{cluster => OldCluster},

    %% N1 is leader and adds N4 as a join (cluster change at index 4 term 5).
    %% This goes through append_cluster_change, which sets previous_cluster.
    Command = {command, {'$ra_join', meta(), N4, await_consensus}},
    {leader, #{cluster_index_term := {4, 5},
               cluster := #{N1 := _, N2 := _, N3 := _, N4 := _}} = State1,
     _} = ra_server:handle_leader(Command, State0),

    %% Sanity: membership should still be `voter` (N1 is in both clusters).
    ?assertEqual(voter, maps:get(membership, State1, voter)),

    %% Case 1: A new leader (N2, term 6) overwrites index 4 with a different
    %% cluster change where N1 has voter_status = promotable.
    N1Promotable = #{membership => promotable, uid => <<"n1">>},
    NewCluster = #{N1 => new_peer_with(#{next_index => 4, match_index => 3,
                                         voter_status => N1Promotable}),
                   N2 => new_peer_with(#{next_index => 4, match_index => 3}),
                   N3 => new_peer_with(#{next_index => 4, match_index => 3})},
    OverwriteCC = {4, 6, {'$ra_cluster_change', meta(),
                          NewCluster, await_consensus}},
    AE1 = #append_entries_rpc{term = 6, leader_id = N2,
                              prev_log_index = 3, prev_log_term = 5,
                              leader_commit = 3,
                              entries = [OverwriteCC]},
    {follower, State2, _} = ra_server:handle_follower(AE1, State1),
    %% The cluster should be NewCluster (3 members, N1 is promotable).
    ?assertEqual({4, 6}, maps:get(cluster_index_term, State2)),
    3 = maps:size(maps:get(cluster, State2)),
    %% Key assertion: membership should be updated to promotable for N1.
    ?assertEqual(promotable, maps:get(membership, State2)),

    %% Case 2: Test the revert path. Starting from State1 (leader stepped
    %% down, cluster change at index 4 term 5 added N4, previous_cluster
    %% is set to OldCluster). A new leader sends a noop at index 4 term 7,
    %% which triggers the revert to previous_cluster.
    NoopEntry = {4, 7, {noop, meta(), 1}},
    AE2 = #append_entries_rpc{term = 7, leader_id = N2,
                              prev_log_index = 3, prev_log_term = 5,
                              leader_commit = 3,
                              entries = [NoopEntry]},
    {follower, State3, _} = ra_server:handle_follower(AE2, State1),
    %% The cluster should revert to OldCluster (N1, N2, N3).
    RevertedCluster = maps:get(cluster, State3),
    #{N1 := _, N2 := _, N3 := _} = RevertedCluster,
    3 = maps:size(RevertedCluster),
    %% Key assertion: membership should be updated (voter, since N1 has
    %% no voter_status in OldCluster and falls back to current default).
    ?assertEqual(voter, maps:get(membership, State3)),
    ok.

is_new(_Config) ->
    Id = some_id,
    Args = #{cluster_name => Id,
             id => {ra, node()},
             uid => <<"ra">>,
             initial_members => [],
             log_init_args => #{uid => <<>>},
             machine => {simple, fun erlang:'+'/2, 0}},
    NewState = ra_server:init(Args),
    {leader, State, _} = ra_server:handle_leader(usr_cmd(1), NewState),
    false = ra_server:is_new(State),
    NewState = ra_server:init(Args),
    true = ra_server:is_new(NewState),
    ok.

command(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    State = base_state(3, ?FUNCTION_NAME),
    Meta = meta(),
    Cmd = {'$usr', Meta, <<"hi4">>, after_log_append},
    AE = #append_entries_rpc{entries = [{4, 5, Cmd}],
                             leader_id = N1,
                             term = 5,
                             prev_log_index = 3,
                             prev_log_term = 5,
                             leader_commit = 3
                            },
    From = maps:get(from, Meta),
    {leader, _, [{reply, From, {wrap_reply, {4, 5}}},
                 {send_rpc, N3, AE}, {send_rpc, N2, AE} |
                 _]} =
        ra_server:handle_leader({command, Cmd}, State),
    ok.

leader_enters_from_await_condition(_Config) ->
    State = (base_state(3, ?FUNCTION_NAME))#{cluster_change_permitted => true},
    %% when re-entering leader state from await_condition the
    %% cluster change permitted value should be retained
    ?assertMatch({#{cluster_change_permitted := true}, _},
                 ra_server:handle_state_enter(leader, await_condition, State)),

    ?assertMatch({#{cluster_change_permitted := false}, _},
                 ra_server:handle_state_enter(leader, await_condition,
                                              State#{cluster_change_permitted => false})),

    ?assertMatch({#{cluster_change_permitted := false}, _},
                 ra_server:handle_state_enter(leader, candidate, State)),
    ok.

follower_state_resets_peer_status(_Config) ->
    %% When a server becomes a follower, all peer statuses should be reset
    %% to normal. This prevents stale snapshot sending statuses from
    %% interfering with release cursor conditions.
    N2 = ?N2, N3 = ?N3,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,

    %% Set up peers with non-normal statuses
    SnapshotPid = spawn(fun() -> receive stop -> ok end end),
    Peer2 = maps:get(N2, Cluster0),
    Peer3 = maps:get(N3, Cluster0),
    Cluster1 = Cluster0#{N2 => Peer2#{status => {sending_snapshot, SnapshotPid, 1}},
                         N3 => Peer3#{status => disconnected}},
    State1 = State0#{cluster => Cluster1},

    %% Verify the non-normal statuses are set
    #{cluster := #{N2 := #{status := {sending_snapshot, _, _}},
                   N3 := #{status := disconnected}}} = State1,

    %% Transition to follower state
    {State2, _Effects} = ra_server:handle_state_enter(follower, leader, State1),

    %% Verify all peer statuses are reset to normal
    #{cluster := #{N2 := #{status := normal},
                   N3 := #{status := normal}}} = State2,

    %% Clean up the spawned process
    SnapshotPid ! stop,
    ok.

command_notify(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    State0 = base_state(3, ?FUNCTION_NAME),

    meck:expect(?FUNCTION_NAME,
                apply, fun (_, Cmd, _) -> {Cmd, ok, [{aux, banana}]} end),
    Meta = meta(),
    Cmd = {'$usr', Meta, <<"hi4">>, {notify, 99, self()}},
    AE = #append_entries_rpc{entries = [{4, 5, Cmd}],
                             leader_id = N1,
                             term = 5,
                             prev_log_index = 3,
                             prev_log_term = 5,
                             leader_commit = 3
                            },
    {leader, State1, [{send_rpc, N3, AE}, {send_rpc, N2, AE} | _]} =
        ra_server:handle_leader({command, Cmd}, State0),

    {leader, State, _} =
        ra_server:handle_leader(written_evt(5, {4, 4}), State1),
    AER = #append_entries_reply{success = true,
                                term = 5,
                                next_index = 5,
                                last_index = 4,
                                last_term = 5},

    {leader, _State, [_,
                      {notify, _},
                      {aux,eval},
                      {aux, banana}
                     ]} =
        ra_server:handle_leader({N2, AER}, State),
    ok.

candidate_election(_Config) ->
    N2 = ?N2, N3 = ?N3, N4 = ?N4, N5 = ?N5,
    State = (base_state(5, ?FUNCTION_NAME))#{current_term => 6, votes => 1},
    Reply = #request_vote_result{term = 6, vote_granted = true},
    {candidate, #{votes := 2} = State1, []}
        = ra_server:handle_candidate(Reply, State),
    % denied
    NegResult = #request_vote_result{term = 6, vote_granted = false},
    {candidate, #{votes := 2}, []}
        = ra_server:handle_candidate(NegResult, State1),
    % newer term should make candidate stand down
    HighTermResult = #request_vote_result{term = 7, vote_granted = false},
    {follower, #{current_term := 7}, []}
        = ra_server:handle_candidate(HighTermResult, State1),

    EffectiveMacVer = 0,
    MacVer = EffectiveMacVer + 1,
    meck:expect(ra_machine, version, fun (_) -> MacVer end),

    % quorum has been achieved - candidate becomes leader
    PeerState = new_peer_with(#{next_index => 3+1, % leaders last log index + 1
                                match_index => 0}), % initd to 0
    % when candidate becomes leader the next operation should be a noop
    % and all peers should be initialised with the appropriate state
    % Also rpcs for all members should be issued
    {leader, #{cluster := #{N2 := PeerState,
                            N3 := PeerState,
                            N4 := PeerState,
                            N5 := PeerState}} = State2,
     [
      {next_event, cast, {command, {noop, _, EffectiveMacVer}} = Noop},
      {send_rpc, N2, {info_rpc, _, _, _}},
      {send_rpc, N3, {info_rpc, _, _, _}},
      {send_rpc, N4, {info_rpc, _, _, _}},
      {send_rpc, N5, {info_rpc, _, _, _}}

     ]} = ra_server:handle_candidate(Reply, State1),

    {leader, _,
     [
      {send_rpc, N5, #append_entries_rpc{}},
      {send_rpc, N4, _},
      {send_rpc, N3, _},
      {send_rpc, N2, _}
     ]} = ra_server:handle_leader(Noop, State2),
    ok.

pre_vote_election(_Config) ->
    Token = make_ref(),
    State = (base_state(5, ?FUNCTION_NAME))#{votes => 1,
                             membership => voter,
                             pre_vote_token => Token},
    Reply = #pre_vote_result{term = 5, token = Token, vote_granted = true},
    {pre_vote, #{votes := 2} = State1, []}
        = ra_server:handle_pre_vote(Reply, State),

    %% different token is ignored
    {pre_vote, #{votes := 1}, []}
        = ra_server:handle_pre_vote(Reply#pre_vote_result{token = make_ref()},
                                  State),
    % denied
    NegResult = #pre_vote_result{term = 5, token = Token,
                                 vote_granted = false},
    {pre_vote, #{votes := 2}, []}
        = ra_server:handle_pre_vote(NegResult, State1),

    % newer term should make pre_vote revert to follower
    HighTermResult = #pre_vote_result{term = 6, token = Token,
                                      vote_granted = false},
    {follower, #{current_term := 6, votes := 0}, []}
        = ra_server:handle_pre_vote(HighTermResult, State1),

    % quorum has been achieved - pre_vote becomes candidate
    {candidate,
     #{current_term := 6}, _} = ra_server:handle_pre_vote(Reply, State1).

pre_vote_election_non_voter(_Config) ->
    Token = make_ref(),
    State = (base_state(5, ?FUNCTION_NAME))#{votes => 1,
                             membership => promotable,
                             pre_vote_token => Token},
    Reply = #pre_vote_result{term = 5, token = Token, vote_granted = true},
    % non-voter should ignore pre-vote
    {pre_vote, #{votes := 1}, []} = ra_server:handle_pre_vote(Reply, State).

pre_vote_election_reverts(_Config) ->
    N2 = ?N2,
    Token = make_ref(),
    State = (base_state(5, ?FUNCTION_NAME))#{votes => 1,
                             pre_vote_token => Token},
    % request vote with higher term
    VoteRpc = #request_vote_rpc{term = 6, candidate_id = N2,
                                last_log_index = 3, last_log_term = 5},
    {follower, #{current_term := 6, votes := 0}, [{next_event, VoteRpc}]}
        = ra_server:handle_pre_vote(VoteRpc, State),
    %  append entries rpc with equal term
    AE = #append_entries_rpc{term = 5, leader_id = ?N2, prev_log_index = 3,
                             prev_log_term = 5, leader_commit = 3},
    {follower, #{current_term := 5, votes := 0}, [{next_event, AE}]}
        = ra_server:handle_pre_vote(AE, State),
    % and higher term
    AETerm6 = AE#append_entries_rpc{term = 6},
    {follower, #{current_term := 6, votes := 0}, [{next_event, AETerm6}]}
        = ra_server:handle_pre_vote(AETerm6, State),

    % install snapshot rpc
    ISR = #install_snapshot_rpc{term = 5, leader_id = N2,
                                meta = #{index => 3,
                                         term => 5,
                                         cluster => #{},
                                         machine_version => 0},
                                chunk_state = {1, last},
                                data = []},
    {follower, #{current_term := 5, votes := 0}, [{next_event, ISR}]}
        = ra_server:handle_pre_vote(ISR, State),
    ok.

candidate_receives_pre_vote(_Config) ->
    % candidate ignores an pre_vote_rpc with lower term and lower index
    Token = make_ref(),
    State = (base_state(5, ?FUNCTION_NAME))#{votes => 1},
    PreVoteRpc = #pre_vote_rpc{term = 5, candidate_id = ?N1,
                               token = Token,
                               machine_version = 0,
                               last_log_index = 3, last_log_term = 5},
    % candidate replies `#pre_vote_result{vote_granted=true}` for not lower index
    {candidate, #{},
     [{reply, #pre_vote_result{token = Token, vote_granted = true}}]}
        = ra_server:handle_candidate(PreVoteRpc, State),

    % candidate replies `#pre_vote_result{vote_granted=false}` for lower index
    {candidate, #{},
     [{reply, #pre_vote_result{token = Token, vote_granted = false}}]}
        = ra_server:handle_candidate(PreVoteRpc#pre_vote_rpc{last_log_index = 2}, State),

    % candidate abdicates for higher term
    {follower, #{current_term := 6}, _}
        = ra_server:handle_candidate(PreVoteRpc#pre_vote_rpc{term = 6}, State),

    ok.

leader_receives_pre_vote(_Config) ->
    % leader should emit rpcs to all nodes immediately upon receiving
    % an pre_vote_rpc to put upstart followers back in their place
    Token = make_ref(),
    State = (base_state(5, ?FUNCTION_NAME))#{votes => 1},
    PreVoteRpc = #pre_vote_rpc{term = 5, candidate_id = ?N1,
                               token = Token,
                               machine_version = 0,
                               last_log_index = 3, last_log_term = 5},
    {leader, #{}, [
                   {send_rpc, _, _},
                   {send_rpc, _, _},
                   {send_rpc, _, _},
                   {send_rpc, _, _}
                   | _]}
        = ra_server:handle_leader(PreVoteRpc, State),
    % leader abdicates for higher term
    {follower, #{current_term := 6}, _}
        = ra_server:handle_leader(PreVoteRpc#pre_vote_rpc{term = 6}, State),
    ok.

leader_pre_vote_sends_snapshot_to_backoff_peer(_Config) ->
    N2 = ?N2,
    State0 = (base_state(3, ?FUNCTION_NAME))#{votes => 1},
    #{cluster := Cluster0} = State0,
    Peer2 = maps:get(N2, Cluster0),
    Cluster1 = Cluster0#{N2 => Peer2#{status => {snapshot_backoff, 2}}},
    State = State0#{cluster => Cluster1},

    Token = make_ref(),
    PreVoteRpc = #pre_vote_rpc{term = 5, candidate_id = ?N1,
                               token = Token,
                               machine_version = 0,
                               last_log_index = 3, last_log_term = 5},
    {leader, _, Effects} = ra_server:handle_leader(PreVoteRpc, State),

    %% Should have a cancel timer effect for the backoff peer
    true = lists:any(fun({cancel_snapshot_retry_timer, P}) when P =:= N2 -> true;
                        (_) -> false
                     end, Effects),
    %% Should also have a send_rpc for the backoff peer
    true = lists:any(fun({send_rpc, P, _}) when P =:= N2 -> true;
                        (_) -> false
                     end, Effects),
    ok.

leader_receives_install_snapshot_rpc(_Config) ->
    % leader step down when receiving an install snapshot rpc with a higher
    % term
    State  = #{current_term := Term,
               last_applied := Idx} = (base_state(5, ?FUNCTION_NAME))#{votes => 1},
    ISRpc = #install_snapshot_rpc{term = Term + 1, leader_id = ?N5,
                                  meta = #{index => Idx,
                                           term => Term,
                                           cluster => #{},
                                           machine_version => 0},
                                  chunk_state = {1, last},
                                  data = []},
    {follower, #{}, [{next_event, ISRpc}]}
        = ra_server:handle_leader(ISRpc, State),
    % leader ignores lower term
    {leader, State, _}
        = ra_server:handle_leader(ISRpc#install_snapshot_rpc{term = Term - 1},
                                  State),
    ok.

follower_installs_snapshot(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState = #{cluster := Config}, _}} =
        init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    LastTerm = 1, % snapshot term
    Term = 2, % leader term
    Idx = 3,
    ct:pal("FState ~p", [FState]),
    ISRpc = #install_snapshot_rpc{term = Term, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm, Config),
                                  chunk_state = {1, last},
                                  data = []},
    {receive_snapshot, FState1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpc, FState#{current_term => Term}),

    meck:expect(ra_snapshot, complete_accept,
                fun (_, _, _, S) ->
                        {S, [], [], []}
                end),
    meck:expect(ra_snapshot, accepting, fun (_) -> {Idx, Term} end),
    {follower, #{current_term := Term,
                 commit_index := Idx,
                 last_applied := Idx,
                 cluster := Config,
                 machine_state := [],
                 leader_id := N1},
     [{reply, #install_snapshot_result{}}]} =
        ra_server:handle_receive_snapshot(ISRpc, FState1),

    ok.

follower_installs_snapshot_with_pre(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, State = #{cluster := Config}, _}} =
        init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    LastTerm = 1, % snapshot term
    Term = 2, % leader term
    Idx = 3,
    meck:expect(ra_snapshot, accepting, fun (_) -> {Idx, Term} end),
    ISRpcInit = #install_snapshot_rpc{term = Term, leader_id = N1,
                                      meta = snap_meta(Idx, LastTerm, Config),
                                      chunk_state = {0, init},
                                      data = []},
    %% the init message starts the process
    {receive_snapshot, State1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpcInit, State#{current_term => Term}),

    %% actually process init message in the correct state
    {receive_snapshot, State2, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpc, State1),

    %% check a higher snapshot index reverts to follower
    {follower, _, [{next_event, _}]} =
        ra_server:handle_receive_snapshot(
          ISRpcInit#install_snapshot_rpc{meta = snap_meta(Idx + 1, LastTerm, Config)},
          State1),
    %% now send a pre message
    ISRpcPre = ISRpcInit#install_snapshot_rpc{chunk_state = {0, pre},
                                              data = [{2, 1, <<"e1">>}]},
    {receive_snapshot, State3, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpcPre, State2),

    %% test that init returns to follower and retries
    {follower, State3b, [{next_event, ISRpcInit}]} =
        ra_server:handle_receive_snapshot(ISRpcInit, State3),
    ?assertNot(maps:is_key(snapshot_phase, State3b)),

    meck:expect(ra_snapshot, complete_accept,
                fun (Mac, _, _, S) ->
                        {S, Mac, [], []}
                end),

    %% finally process the actual snapshot
    ISRpc1 = ISRpc#install_snapshot_rpc{chunk_state = {1, last},
                                        data = [2]},
    {follower, #{current_term := Term,
                 commit_index := Idx,
                 last_applied := Idx,
                 cluster := Config,
                 machine_state := [2],
                 leader_id := N1} = _State,
     [{reply, #install_snapshot_result{}}]} =
        ra_server:handle_receive_snapshot(ISRpc1, State3),
    ok.

follower_aborts_snapshot_with_pre(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, State = #{cluster := Config}, _}} =
        init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    LastTerm = 1, % snapshot term
    Term = 2, % leader term
    Idx = 3,
    meck:expect(ra_snapshot, accepting, fun (_) -> {Idx, Term} end),
    ISRpcInit = #install_snapshot_rpc{term = Term, leader_id = N1,
                                      meta = snap_meta(Idx, LastTerm, Config),
                                      chunk_state = {0, init},
                                      data = []},
    %% the init message starts the process
    {receive_snapshot, State1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpcInit, State#{current_term => Term}),

    %% actually process init message in the correct state
    {receive_snapshot, State2, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpc, State1),

    %% now send a pre message
    ISRpcPre = ISRpcInit#install_snapshot_rpc{chunk_state = {0, pre},
                                              data = [{2, 1, <<"e1">>}]},
    {receive_snapshot, State3, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpcPre, State2),
    ?assertMatch(#{log := #{last_index := 2}},
                 ra_server:overview(State3)),

    {follower, State3b, []} =
        ra_server:handle_receive_snapshot(receive_snapshot_timeout, State3),
    ?assertNot(maps:is_key(snapshot_phase, State3b)),
    %% assert the aborted install reset the log
    ?assertMatch(#{log := #{last_index := 0}},
                 ra_server:overview(State3b)),
    ok.

%% @doc Test snapshot receive restart during pre-phase with different snapshot.
%% When a new snapshot init is received while receiving pre-phase data for
%% a different snapshot, the old snapshot should be aborted and the new one started.
follower_restarts_snapshot_during_pre_phase(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, State = #{cluster := Config}, _}} =
        init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    LastTermA = 1, % snapshot A term
    TermA = 2, % leader term for snapshot A
    IdxA = 3,
    meck:expect(ra_snapshot, accepting, fun (_) -> {IdxA, TermA} end),

    %% Start receiving snapshot A
    ISRpcInitA = #install_snapshot_rpc{term = TermA, leader_id = N1,
                                       meta = snap_meta(IdxA, LastTermA, Config),
                                       chunk_state = {0, init},
                                       data = []},
    {receive_snapshot, State1,
     [{next_event, ISRpcA}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpcInitA, State#{current_term => TermA}),

    %% Actually process init message in the correct state
    {receive_snapshot, State2, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpcA, State1),

    %% Send pre-phase data for snapshot A
    ISRpcPreA = ISRpcInitA#install_snapshot_rpc{chunk_state = {0, pre},
                                                data = [{2, 1, <<"dataA1">>}]},
    {receive_snapshot, State3, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpcPreA, State2),
    %% Verify pre-phase data was written
    ?assertMatch(#{log := #{last_index := 2}},
                 ra_server:overview(State3)),

    %% Now receive init for snapshot B (different snapshot, higher term)
    LastTermB = 2, % snapshot B term
    TermB = 3, % leader term for snapshot B
    IdxB = 5,
    meck:expect(ra_snapshot, accepting, fun (_) -> {IdxB, TermB} end),

    ISRpcInitB = #install_snapshot_rpc{term = TermB, leader_id = N1,
                                       meta = snap_meta(IdxB, LastTermB, Config),
                                       chunk_state = {0, init},
                                       data = []},

    %% This should abort snapshot A and revert to follower for retry
    {follower, State4, [{next_event, ISRpcInitB}]} =
        ra_server:handle_receive_snapshot(ISRpcInitB, State3),
    ?assertNot(maps:is_key(snapshot_phase, State4)),
    %% Log should be reset (snapshot A's sparse entries cleaned up)
    ?assertMatch(#{log := #{last_index := 0}},
                 ra_server:overview(State4)),

    %% Now start snapshot B properly
    {receive_snapshot, State5,
     [{next_event, ISRpcB}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpcInitB, State4),

    {receive_snapshot, State6, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpcB, State5),

    %% Send pre-phase data for snapshot B
    ISRpcPreB = ISRpcInitB#install_snapshot_rpc{chunk_state = {0, pre},
                                                data = [{4, 2, <<"dataB1">>}]},
    {receive_snapshot, State7, [{reply, _}]} =
        ra_server:handle_receive_snapshot(ISRpcPreB, State6),
    %% Verify only snapshot B's pre-phase data is present
    ?assertMatch(#{log := #{last_index := 4}},
                 ra_server:overview(State7)),

    %% Complete snapshot B
    meck:expect(ra_snapshot, complete_accept,
                fun (Mac, _, _, S) ->
                        {S, Mac, [], []}
                end),
    ISRpcLastB = ISRpcInitB#install_snapshot_rpc{chunk_state = {1, last},
                                                 data = [data_b]},
    {follower, #{current_term := TermB,
                 commit_index := IdxB,
                 last_applied := IdxB,
                 machine_state := [data_b],
                 leader_id := N1}, [{reply, #install_snapshot_result{}}]} =
        ra_server:handle_receive_snapshot(ISRpcLastB, State7),
    ok.

follower_ignores_installs_snapshot_with_higher_machine_version(_Config) ->
    %% currently followers cannot correctly handle snapshots with a higher
    %% machine version so have to ignore them
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState = #{cluster := Config}, _}}
    = init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    LastTerm = 1, % snapshot term
    Term = 2, % leader term
    Idx = 3,
    ISRpc = #install_snapshot_rpc{term = Term, leader_id = N1,
                                  meta = #{index => Idx,
                                           term => LastTerm,
                                           cluster => dehydrate_cluster(Config),
                                           machine_version => 1},
                                  chunk_state = {1, last},
                                  data = []},
    {follower, FState, _} =
        ra_server:handle_follower(ISRpc, FState),

    ok.

follower_receives_stale_snapshot(_Config) ->
    N1 = ?N1,
    FState0 = base_state(3, ra_queue),
    FState = FState0#{last_applied => 3},
    LastTerm = 3, % snapshot term
    Idx = 2,
    ISRpc = #install_snapshot_rpc{term = 3, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm,
                                                   maps:get(cluster, FState)),
                                  chunk_state = {1, last},
                                  data = []},
    %% this should be a rare occurrence, rather than implement a special
    %% protocol at this point the server just replies
    {follower, _, [{reply, #install_snapshot_result{term = 5}}]} =
        ra_server:handle_follower(ISRpc, FState),
    ok.

follower_receives_snapshot_lower_than_last_applied(_Config) ->
    N1 = ?N1,
    FState0 = base_state(3, ra_queue),
    FState = FState0#{last_applied => 3},
    LastTerm = 5, % snapshot term
    Idx = 3,
    ISRpc = #install_snapshot_rpc{term = 6, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm,
                                                   maps:get(cluster, FState)),
                                  chunk_state = {1, last},
                                  data = []},
    %% this should be a rare occurrence, rather than implement a special
    %% protocol at this point the server just replies
    {follower, _, [{reply, #append_entries_reply{term = 6,
                                                 next_index = 4}}]} =
        ra_server:handle_follower(ISRpc, FState),
    ok.

receive_snapshot_timeout(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState0 = #{cluster := Config,
                            current_term := CurTerm}, _}}
    = init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    FState = FState0#{last_applied => 3},
    LastTerm = 1, % snapshot term
    Idx = 6,
    ISRpc = #install_snapshot_rpc{term = CurTerm, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm, Config),
                                  chunk_state = {1, last},
                                  data = []},
    {receive_snapshot, FState1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpc, FState),

    %% revert back to follower on timeout
    {follower, #{log := Log}, _}
    = ra_server:handle_receive_snapshot(receive_snapshot_timeout, FState1),
    %% snapshot should be aborted
    SS = ra_log:snapshot_state(Log),
    undefined = ra_snapshot:accepting(SS),
    ok.

receive_snapshot_new_leader_aer(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState0 = #{cluster := Config,
                            current_term := CurTerm,
                            commit_index := CommitIdx}, _}}
    = init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    FState = FState0#{last_applied => 3},
    LastTerm = 1, % snapshot term
    Idx = 6,
    ISRpc = #install_snapshot_rpc{term = CurTerm, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm, Config),
                                  chunk_state = {1, last},
                                  data = []},
    {receive_snapshot, FState1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpc, FState),

    %% revert back to follower on next-term AER
    AER = #append_entries_rpc{term = CurTerm + 1, leader_id = N1,
                              prev_log_index = CommitIdx,
                              prev_log_term = CurTerm,
                              leader_commit = CommitIdx,
                              entries = []},
    {follower, #{log := Log, current_term := NewTerm}, _}
    = ra_server:handle_receive_snapshot(AER, FState1),
    %% term should be updated
    NewTerm = CurTerm + 1,
    %% snapshot should be aborted
    SS = ra_log:snapshot_state(Log),
    undefined = ra_snapshot:accepting(SS),
    ok.

receive_snapshot_request_vote_higher_term(_Config) ->
    %% When receiving a request_vote_rpc with a higher term while in
    %% receive_snapshot state, we should abort the snapshot and transition
    %% to follower to participate in the election
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState0 = #{cluster := Config,
                            current_term := CurTerm}, _}}
    = init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    FState = FState0#{last_applied => 3},
    LastTerm = 1,
    Idx = 6,
    ISRpc = #install_snapshot_rpc{term = CurTerm, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm, Config),
                                  chunk_state = {1, last},
                                  data = []},
    {receive_snapshot, FState1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpc, FState),

    %% Now receive a request_vote_rpc with a higher term
    HigherTerm = CurTerm + 1,
    VoteRpc = #request_vote_rpc{term = HigherTerm,
                                candidate_id = N2,
                                last_log_index = 5,
                                last_log_term = 1},
    {follower, #{log := Log, current_term := NewTerm}, [{next_event, VoteRpc}]}
        = ra_server:handle_receive_snapshot(VoteRpc, FState1),
    %% term should be updated
    NewTerm = HigherTerm,
    %% snapshot should be aborted
    SS = ra_log:snapshot_state(Log),
    undefined = ra_snapshot:accepting(SS),
    ok.

receive_snapshot_request_vote_lower_term(_Config) ->
    %% When receiving a request_vote_rpc with a lower or equal term while in
    %% receive_snapshot state, we should reject the vote without aborting
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState0 = #{cluster := Config,
                            current_term := CurTerm}, _}}
    = init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    FState = FState0#{last_applied => 3},
    LastTerm = 1,
    Idx = 6,
    ISRpc = #install_snapshot_rpc{term = CurTerm, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm, Config),
                                  chunk_state = {1, last},
                                  data = []},
    {receive_snapshot, FState1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpc, FState),

    %% Now receive a request_vote_rpc with lower term
    LowerTerm = CurTerm - 1,
    VoteRpc = #request_vote_rpc{term = LowerTerm,
                                candidate_id = N2,
                                last_log_index = 5,
                                last_log_term = 1},
    {receive_snapshot, FState1,
     [{reply, #request_vote_result{term = CurTerm, vote_granted = false}}]}
        = ra_server:handle_receive_snapshot(VoteRpc, FState1),

    %% Also test with equal term
    VoteRpcEqual = #request_vote_rpc{term = CurTerm,
                                     candidate_id = N2,
                                     last_log_index = 5,
                                     last_log_term = 1},
    {receive_snapshot, FState1,
     [{reply, #request_vote_result{term = CurTerm, vote_granted = false}}]}
        = ra_server:handle_receive_snapshot(VoteRpcEqual, FState1),
    ok.

receive_snapshot_pre_vote(_Config) ->
    %% When receiving a pre_vote_rpc while in receive_snapshot state,
    %% we should handle it without aborting the snapshot
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState0 = #{cluster := Config,
                            current_term := CurTerm}, _}}
    = init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    FState = FState0#{last_applied => 3},
    LastTerm = 1,
    Idx = 6,
    ISRpc = #install_snapshot_rpc{term = CurTerm, leader_id = N1,
                                  meta = snap_meta(Idx, LastTerm, Config),
                                  chunk_state = {1, last},
                                  data = []},
    {receive_snapshot, FState1,
     [{next_event, ISRpc}, {record_leader_msg, _}]} =
        ra_server:handle_follower(ISRpc, FState),

    %% Now receive a pre_vote_rpc - should stay in receive_snapshot
    Token = make_ref(),
    PreVoteRpc = #pre_vote_rpc{term = CurTerm + 1,
                               candidate_id = N2,
                               last_log_index = 5,
                               last_log_term = 1,
                               machine_version = 0,
                               token = Token},
    {receive_snapshot, _FState2, Effects}
        = ra_server:handle_receive_snapshot(PreVoteRpc, FState1),
    %% Should have a reply effect with pre_vote_result
    ?assert(lists:any(fun({reply, #pre_vote_result{}}) -> true;
                         (_) -> false
                      end, Effects)),
    ok.

receive_snapshot_catchall_drops_unknown(_Config) ->
    %% Verify that the catch-all clause in handle_receive_snapshot
    %% drops unknown messages without returning a permanent error
    State = base_state(3, ?FUNCTION_NAME),
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot(some_unknown_message, State),
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot({weird, tuple, msg}, State),
    ok.

snapshotted_follower_received_append_entries(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    #{N3 := {_, FState00 = #{cluster := Config}, _}} =
        init_servers([N1, N2, N3], {module, ra_queue, #{}}),
    Term = 2, % leader term
    Idx = 3,
    meck:expect(ra_log, recover_snapshot,
                fun (_) ->
                        {#{index => Idx,
                           term => Term,
                           cluster => dehydrate_cluster(Config),
                           machine_version => 0},
                         []}
                end),
    ISRpc = #install_snapshot_rpc{term = Term, leader_id = N1,
                                  meta = snap_meta(Idx, Term, Config),
                                  chunk_state = {1, last},
                                  data = []},

    meck:expect(ra_log, last_index_term,
                fun (_) -> {Idx, Term} end),
    meck:expect(ra_snapshot, complete_accept,
                fun (_, _, _, S) ->
                        {S, [], [], []}
                end),
    {receive_snapshot, FState0, _} = ra_server:handle_follower(ISRpc, FState00),
    meck:expect(ra_snapshot, accepting, fun (_) -> {Idx, Term} end),
    {follower, FState1, _} = ra_server:handle_receive_snapshot(ISRpc, FState0),

    meck:expect(ra_log, snapshot_index_term,
                fun (_) -> {Idx, Term} end),

    Cmd = usr({enc, banana}),
    AER = #append_entries_rpc{entries = [{4, 2, Cmd}],
                              leader_id = N1,
                              term = Term,
                              prev_log_index = 3, % snapshot index
                              prev_log_term = Term,
                              leader_commit = 4 % entry is already committed
                             },

    {follower, _FState, [{cast, N1, {N3, #append_entries_reply{success = true}}}]} =
        begin
            {follower, Int, _} =
                ra_server:handle_follower(AER, FState1),
            ra_server:handle_follower(written_evt(2, {4, 4}), Int)
        end,
    ok.

leader_received_append_entries_reply_with_stale_last_index(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    Term = 2,
    N2NextIndex = 3,
    Log = lists:foldl(fun(E, L) ->
                              ra_log:append_sync(E, L)
                      end, ra_log:init(#{system_config => ra_system:default_config(),
                                         uid => <<>>}),
                      [{1, 1, {noop, meta(), 1}},
                       {2, 2, {'$usr', meta(), {enq, apple}, after_log_append}},
                       {3, 5, {2, {'$usr', meta(), {enq, pear}, after_log_append}}}]),
    Cfg = #cfg{id = N1,
               uid = <<"n1">>,
               log_id = <<"n1">>,
               metrics_key = n1,
               metrics_labels = #{},
               machine = {machine, ra_machine_simple,
                            #{simple_fun => ?MACFUN,
                              initial_state => <<>>}}, % just keep last applied value
               machine_version = 0,
               machine_versions = [{0, 0}],
               effective_machine_version = 0,
               effective_machine_module = ra_machine_simple,
               system_config = ra_system:default_config()
              },
    Leader0 = #{cfg => Cfg,
                cluster =>
                #{N1 => new_peer_with(#{match_index => 0}), % current leader in term 2
                  N2 => new_peer_with(#{match_index => 0,
                                        next_index => N2NextIndex}), % stale peer - previous leader
                  N3 => new_peer_with(#{match_index => 3,
                                        next_index => 4,
                                        commit_index_sent => 3})}, % up-to-date peer
                cluster_change_permitted => true,
                cluster_index_term => {0,0},
                commit_index => 3,
                current_term => Term,
                last_applied => 4,
                log => Log,
                machine_state => [{4,apple}],
                query_index => 0,
                queries_waiting_heartbeats => queue:new(),
                pending_consistent_queries => []},
    AER = #append_entries_reply{success = false,
                                term = Term,
                                next_index = 3,
                                last_index = 2, % refer to stale entry
                                last_term = 1}, % in previous term
    % should decrement next_index for n2
    % ExpectedN2NextIndex = 2,
    {leader, #{cluster := #{N2 := #{next_index := 4}}},
     [{send_rpc, N2, #append_entries_rpc{entries = [{2, _, _}, {3, _, _}]}}]}
       = ra_server:handle_leader({N2, AER}, Leader0),
    ok.


leader_receives_install_snapshot_result(_Config) ->
    N1 = ?N1, N2 = ?N2, N3 = ?N3,
    MacVer = {0, 1, ?MODULE},
    % should update peer next_index
    Term = 1,
    Log0 = lists:foldl(fun(E, L) ->
                              ra_log:append_sync(E, L)
                      end, ra_log:init(#{system_config => ra_system:default_config(),
                                         uid => <<>>}),
                      [{1, 1, {noop, meta(), MacVer}},
                       {2, 1, {noop, meta(), MacVer}},
                       {3, 1, {'$usr', meta(), {enq,apple}, after_log_append}},
                       {4, 1, {'$usr', meta(), {enq,pear}, after_log_append}}]),
    mock_machine(?FUNCTION_NAME),
    Cfg = #cfg{id = ?N1,
               uid = <<"n1">>,
               log_id = <<"n1">>,
               metrics_key = n1,
               metrics_labels = #{},
               machine = {machine, ?FUNCTION_NAME, #{}},
               machine_version = 0,
               machine_versions = [{0, 0}],
               effective_machine_version = 1,
               effective_machine_module = ra_machine_simple,
               system_config = ra_system:default_config()
              },
    Leader = #{cfg => Cfg,
               cluster =>
               #{N1 => new_peer_with(#{match_index => 0}),
                 N2 => new_peer_with(#{match_index => 4, next_index => 5,
                                       commit_index_sent => 4}),
                 N3 => new_peer_with(#{match_index => 0, next_index => 1})},
               cluster_change_permitted => true,
               cluster_index_term => {0,0},
               commit_index => 4,
               current_term => Term,
               last_applied => 4,
               log => Log0,
               machine_state => [{4,apple}],
               query_index => 0,
               queries_waiting_heartbeats => queue:new(),
               pending_consistent_queries => []},
    ISR = #install_snapshot_result{term = Term,
                                   last_index = 2,
                                   last_term = 1},
    {leader, #{cluster := #{N3 := #{match_index := 2,
                                    commit_index_sent := 4,
                                    next_index := 5}}},
     Effects} = ra_server:handle_leader({N3, ISR}, Leader),
    ?assert(lists:any(fun({send_rpc, {n3, _},
                           #append_entries_rpc{entries = [{3, _, _},
                                                          {4, _, _}]}}) ->
                              true;
                         (_) -> false end, Effects)),
    ok.

leader_received_install_snapshot_result_and_promotes_voter(_Config) ->
    N2 = ?N2, N3 = ?N3, State = base_state(3, ?FUNCTION_NAME),
    State1 = set_peer_voter_status(State, N3, #{membership => promotable,
                                                target => 3}),
    ISR = #install_snapshot_result{term = 5,
                                   last_index = 3,
                                   last_term = 5},
    {leader, _,
     [{send_rpc, N2, #append_entries_rpc{entries = []}},
      {next_event,
       {command, {'$ra_join', _,
                     #{id := N3, voter_status := #{membership := voter}},
        noreply}}}]} = ra_server:handle_leader({N3, ISR}, State1),
    ok.

leader_received_append_entries_reply_and_promotes_voter(_Config) ->
    N3 = ?N3, State = base_state(3, ?FUNCTION_NAME),
    AER = #append_entries_reply{term = 5, success = true,
                                next_index = 5,
                                last_index = 4, last_term = 5},

    % Permanent voter
    State1 = set_peer_voter_status(State, N3, #{membership => voter}),
    {leader, _,
     [{next_event,info,pipeline_rpcs}]
    } = ra_server:handle_leader({N3, AER}, State1),

    % Permanent non-voter
    State2 = set_peer_voter_status(State, N3, #{membership => non_voter}),
    {leader, _,
     [{next_event,info,pipeline_rpcs}]
    } = ra_server:handle_leader({N3, AER}, State2),

    % Promotion
    State3 = set_peer_voter_status(State, N3,
        #{membership => promotable, target => 4}),
    {leader, _,
     [{next_event,info,pipeline_rpcs},
      {next_event, {command, {'$ra_join', _, #{id := N3, voter_status := #{membership := voter}}, _}}}]
    } = ra_server:handle_leader({N3, AER}, State3).

follower_heartbeat(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      query_index := QIndex,
      cluster := Cluster,
      cfg := #cfg{id = Id},
      leader_id := LeaderId} = State,
    #{Id := _} = Cluster,
    NewQueryIndex = QIndex + 1,
    LowerTerm = Term - 1,
    Heartbeat = #heartbeat_rpc{query_index = NewQueryIndex,
                               leader_id = ?N1,
                               term = Term},

    %% Return lower term. No changes in state
    {follower,
     State,
     [{cast, LeaderId, {Id, #heartbeat_reply{term = Term,
                                             query_index = NewQueryIndex}}}]}
        = ra_server:handle_follower(Heartbeat#heartbeat_rpc{term = LowerTerm}, State),

    %% Reply to the same term
    {follower,
     State,
     [{cast,
       LeaderId,
       {Id, #heartbeat_reply{term = Term,
                             query_index = NewQueryIndex}}}]}
        = ra_server:handle_follower(Heartbeat#heartbeat_rpc{term = Term}, State),

    %% Reply to a higher term. Update follower term.
    NewTerm = Term + 1,
    {follower,
     #{current_term := NewTerm,
       voted_for := undefined},
     [{cast,
       LeaderId,
       {Id, #heartbeat_reply{term = NewTerm,
                             query_index = NewQueryIndex}}}]}
        = ra_server:handle_follower(Heartbeat#heartbeat_rpc{term = NewTerm}, State).

follower_heartbeat_reply(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term, leader_id := LeaderId} = State,
    HeartbeatReply = #heartbeat_reply{term = Term, query_index = 2},

    %% Ignore lower or same term
    {follower, State, []}
        = ra_server:handle_follower({LeaderId, HeartbeatReply}, State),
    {follower, State, []}
        = ra_server:handle_follower({LeaderId, HeartbeatReply#heartbeat_reply{term = Term - 1}}, State),

    %% Update term if the term is higher
    NewTerm = Term + 1,
    {follower, #{current_term := NewTerm,
                 voted_for := undefined}, []}
        = ra_server:handle_follower({LeaderId,
                                     HeartbeatReply#heartbeat_reply{term = NewTerm}}, State).

candidate_heartbeat(_Config) ->
    N1 = ?N1,
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      leader_id := LeaderId,
      cfg := #cfg{id = Id},
      query_index := QueryIndex} = State,
    NewQueryIndex = QueryIndex + 1,
    Heartbeat = #heartbeat_rpc{query_index = NewQueryIndex,
                               term = Term,
                               leader_id = N1},

    %% Same term heartbeat is delayed and changes to follower
    {follower, State, [{next_event, Heartbeat}]}
        = ra_server:handle_candidate(Heartbeat, State),

    %% Higher term updates the candidate term and changes to follower
    NewTerm = Term + 1,
    HeartbeatHigherTerm = Heartbeat#heartbeat_rpc{term = NewTerm},
    {follower, #{current_term := NewTerm,
                 voted_for := undefined},
     [{next_event, HeartbeatHigherTerm}]}
        = ra_server:handle_candidate(HeartbeatHigherTerm, State),

    %% Lower term does not change state
    LowTerm = Term - 1,
    HeartbeatLowTerm = Heartbeat#heartbeat_rpc{term = LowTerm},
    {candidate, State,
     [{cast,
       LeaderId,
       {Id, #heartbeat_reply{term = Term,
                             query_index = NewQueryIndex}}}]}
        = ra_server:handle_candidate(HeartbeatLowTerm, State).

candidate_heartbeat_reply(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term} = State,

    HeartbeatReply = #heartbeat_reply{term = Term, query_index = 2},
    %% Same term is ignored
    {candidate, State, [{reply, {error, {unsupported_call, _}}}]}
        = ra_server:handle_candidate({{no_peer, node()}, HeartbeatReply}, State),

    %% Lower term is ignored
    {candidate, State, [{reply, {error, {unsupported_call, _}}}]}
        = ra_server:handle_candidate({{no_peer, node()}, HeartbeatReply#heartbeat_reply{term = Term - 1}}, State),

    %% Higher term updates term and changes to follower
    NewTerm = Term + 1,
    {follower, #{current_term := NewTerm,
                 voted_for := undefined}, []}
        = ra_server:handle_candidate({{no_peer, node()}, HeartbeatReply#heartbeat_reply{term = NewTerm}}, State).

candidate_install_snapshot_rpc(_Config) ->
    N1 = ?N1,
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term} = State,
    Meta = #{index => 99, term => 99,
             cluster => #{}, machine_version => 0},
    ISRpc = #install_snapshot_rpc{term = Term, leader_id = N1,
                                  chunk_state = {1, last},
                                  meta = Meta, data = []},

    %% Same term: step down to follower and re-dispatch
    {follower, #{votes := 0}, [{next_event, ISRpc}]}
        = ra_server:handle_candidate(ISRpc, State),

    %% Higher term: step down to follower and re-dispatch
    HigherTermISRpc = ISRpc#install_snapshot_rpc{term = Term + 1},
    {follower, #{votes := 0}, [{next_event, HigherTermISRpc}]}
        = ra_server:handle_candidate(HigherTermISRpc, State),

    %% Lower term: reject with install_snapshot_result
    LowerTermISRpc = ISRpc#install_snapshot_rpc{term = Term - 1},
    {candidate, State,
     [{reply, #install_snapshot_result{term = Term,
                                       last_term = 99,
                                       last_index = 99}}]}
        = ra_server:handle_candidate(LowerTermISRpc, State).

pre_vote_heartbeat(_Config) ->
    State = (base_state(3, ?FUNCTION_NAME))#{votes => 1},
    #{current_term := Term,
      query_index := QueryIndex,
      leader_id := LeaderId,
      cfg := #cfg{id = Id}} = State,
    NewQueryIndex = QueryIndex + 1,
    Heartbeat = #heartbeat_rpc{query_index = NewQueryIndex,
                               term = Term,
                               leader_id = ?N1},

    StateWithoutVotes = State#{votes => 0},
    %% Same term changes to follower and resets votes
    {follower, StateWithoutVotes, [{next_event, Heartbeat}]}
        = ra_server:handle_pre_vote(Heartbeat, State),

    %% Higher term updates term, changes to follower and resets votes
    NewTerm = Term + 1,
    HeartbeatHigherTerm = Heartbeat#heartbeat_rpc{term = NewTerm},
    {follower, #{votes := 0,
                 current_term := NewTerm,
                 voted_for := undefined},
     [{next_event, HeartbeatHigherTerm}]}
        = ra_server:handle_pre_vote(HeartbeatHigherTerm, State),

    %% Lower term does not change state
    LowTerm = Term - 1,
    {pre_vote, State,
     [{cast, LeaderId,
       {Id, #heartbeat_reply{term = Term,
                             query_index = NewQueryIndex}}}]}
        = ra_server:handle_pre_vote(Heartbeat#heartbeat_rpc{term = LowTerm},
                                    State).

pre_vote_heartbeat_reply(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term} = State,

    HeartbeatReply = #heartbeat_reply{term = Term,
                                      query_index = 2},

    %% Heartbeat reply with same term is ignored
    {pre_vote, State, [{reply, {error, {unsupported_call, _}}}]}
        = ra_server:handle_pre_vote({{no_peer, node()}, HeartbeatReply}, State),

    %% Heartbeat reply with lower term is ignored
    {pre_vote, State, [{reply, {error, {unsupported_call, _}}}]}
        = ra_server:handle_pre_vote(
            {{no_peer, node()}, HeartbeatReply#heartbeat_reply{term = Term - 1}},
            State),

    %% Heartbeat reply with higher term updates the term and resets to follower
    NewTerm = Term + 1,
    {follower, #{votes := 0,
                 current_term := NewTerm,
                 voted_for := undefined}, []}
        = ra_server:handle_pre_vote(
            {{no_peer, node()}, HeartbeatReply#heartbeat_reply{term = NewTerm}},
            State).

leader_heartbeat(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      leader_id := LeaderId,
      cfg := #cfg{id = Id},
      query_index := QueryIndex} = State,
    NewQueryIndex = QueryIndex + 1,
    Heartbeat = #heartbeat_rpc{query_index = NewQueryIndex,
                               term = Term,
                               leader_id = LeaderId},

    %% Same term throws an error
    try
        ra_server:handle_leader(Heartbeat, State),
        error(expected_exit)
    catch exit:leader_saw_heartbeat_rpc_in_same_term ->
        ok
    end,

    %% Higher term updates term and changes to follower
    NewTerm = Term + 1,
    HeartbeatHigherTerm = Heartbeat#heartbeat_rpc{term = NewTerm},
    StateWithHigherTerm = set_peer_query_index(
                            State#{current_term => NewTerm,
                                   leader_id => undefined,
                                   voted_for => undefined},
                            Id, 0),
    {follower, StateWithHigherTerm, [{next_event, HeartbeatHigherTerm}]}
        = ra_server:handle_leader(HeartbeatHigherTerm, State),

    %% Lower term does not change state
    LowTerm = Term - 1,
    HeartbeatLowTerm = Heartbeat#heartbeat_rpc{term = LowTerm},
    {leader, State,
     [{cast,
       LeaderId,
       {Id, #heartbeat_reply{term = Term,
                             query_index = NewQueryIndex}}}]}
        = ra_server:handle_leader(HeartbeatLowTerm, State).

leader_heartbeat_reply_node_size_5(_Config) ->
    N3 = ?N3,
    From1 = {self(), make_ref()},
    BaseState = base_state(5, ?FUNCTION_NAME),
    #{current_term := Term,
      cfg := #cfg{id = Id},
      commit_index := CommitIndex} = BaseState,
    QueryIndex = 2,
    QueryRef1 = {query, From1, fun(_) -> query_result1 end, CommitIndex},
    %% Increase self query index to cover more cases
    ReplyingPeerId = ?N2,
    HeartbeatReply = #heartbeat_reply{term = Term,
                                      query_index = QueryIndex},
    WaitingQuery = queue:in({QueryIndex, QueryRef1}, queue:new()),
    State0 = set_peer_query_index(BaseState#{query_index => QueryIndex,
                                             queries_waiting_heartbeats => WaitingQuery},
                                  Id, QueryIndex),

    {leader, State, []}
        = ra_server:handle_leader({ReplyingPeerId, HeartbeatReply}, State0),

    {leader, _, [{reply, From1, {ok, query_result1, Id}}]}
        = ra_server:handle_leader({N3, HeartbeatReply}, State),
    ok.

leader_heartbeat_reply_same_term(_Config) ->
    From1 = {self(), make_ref()},
    From2 = {self(), make_ref()},
    BaseState = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      cfg := #cfg{id = Id},
      commit_index := CommitIndex} = BaseState,
    QueryIndex = 2,
    QueryRef1 = {query, From1, fun(_) -> query_result1 end, CommitIndex},
    QueryRef2 = {query, From2, fun(_) -> query_result2 end, CommitIndex - 1},
    %% Increase self query index to cover more cases
    State = set_peer_query_index(BaseState#{query_index => QueryIndex + 1},
                                 Id, QueryIndex + 1),

    ReplyingPeerId = ?N2,
    HeartbeatReply = #heartbeat_reply{term = Term,
                                      query_index = QueryIndex},

    %% Reply updates query index for peer
    StateWithQueryIndexForPeer = set_peer_query_index(State, ReplyingPeerId,
                                                      QueryIndex),

    {leader, StateWithQueryIndexForPeer, []}
        = ra_server:handle_leader({ReplyingPeerId, HeartbeatReply}, State),

    WaitingQuery = queue:in({QueryIndex, QueryRef1}, queue:new()),
    StateWithQuery = State#{queries_waiting_heartbeats => WaitingQuery},

    %% Reply is ignored if peer is not known
    {leader, StateWithQuery, []}
        = ra_server:handle_leader({{no_peer, node()}, HeartbeatReply}, StateWithQuery),

    %% Reply updates query index but does not apply higher index queries
    LowerQueryIndex = QueryIndex - 1,
    StateWithQueryIndexForPeerAndQueries = set_peer_query_index(StateWithQuery, ReplyingPeerId, LowerQueryIndex),

    {leader, StateWithQueryIndexForPeerAndQueries, []}
        = ra_server:handle_leader(
            {ReplyingPeerId,
             HeartbeatReply#heartbeat_reply{query_index = LowerQueryIndex}},
            StateWithQuery),

    %% Reply applies a query if there is a consensus
    %% A single reply in 3 node cluster is a consensus
    {leader, StateWithQueryIndexForPeer,
     [{reply, From1, {ok, query_result1, Id}}]}
        = ra_server:handle_leader({ReplyingPeerId, HeartbeatReply},
                                  StateWithQuery),

    % %% Reply does not apply a query if there is no consensus
    % %% Set own query_index to lower value to emulate that.
    % %% This will not happen in normal operation, but for three nodes
    % %% it's hard to emulate. For five nodes it is easy.
    % StateWithLowQueryIndex = set_peer_query_index(StateWithQuery, n3,
    %                                               QueryIndex - 1),

    % StateWithLowQueryIndexAndQueryIndexForPeer =
    %     set_peer_query_index(StateWithLowQueryIndex, ReplyingPeerId, QueryIndex),

    % {leader, StateWithLowQueryIndexAndQueryIndexForPeer, []}
    %     = ra_server:handle_leader({ReplyingPeerId, HeartbeatReply},
    %                               StateWithLowQueryIndex),

    HighQueryIndex = QueryIndex + 1,

    WaitingQueries = queue:in({HighQueryIndex, QueryRef2}, WaitingQuery),
    StateWithTwoQueries = State#{queries_waiting_heartbeats => WaitingQueries},

    StateWithHighQueryIndexForPeer = set_peer_query_index(State, ReplyingPeerId, HighQueryIndex),

    {_, WaitingQuery2} = queue:out(WaitingQueries),
    StateWithSecondQuery = StateWithQueryIndexForPeer#{queries_waiting_heartbeats => WaitingQuery2},

    %% Apply single query out of 2 if there is a consensus for some
    {leader, StateWithSecondQuery, [{reply, From1, {ok, query_result1, Id}}]}
        = ra_server:handle_leader({ReplyingPeerId, HeartbeatReply}, StateWithTwoQueries),

    %% Apply multiple queries if there is consensus for all
    HighIndexReply = HeartbeatReply#heartbeat_reply{query_index = HighQueryIndex},
    {leader, StateWithHighQueryIndexForPeer,
     [{reply, From2, {ok, query_result2, Id}},
      {reply, From1, {ok, query_result1, Id}}]}
        = ra_server:handle_leader({ReplyingPeerId, HighIndexReply}, StateWithTwoQueries),
    ok.

leader_consistent_query_delay(_Config) ->

    N2 = ?N2, N3 = ?N3,
    State = (base_state(3, ?FUNCTION_NAME))#{cluster_change_permitted => false},
    #{commit_index := CommitIndex,
      query_index := QueryIndex,
      current_term := Term,
      cfg := #cfg{id = Id}} = State,

    %% If cluster changes are not permitted - delay the heartbeats
    Fun = fun(_) -> query_result end,
    From = {self(), make_ref()},
    From2 = {self(), make_ref()},
    StateWithPending = State#{pending_consistent_queries =>
                              [{query, From, Fun, CommitIndex}]},
    {leader, StateWithPending, []}
        = ra_server:handle_leader({consistent_query, From, Fun}, State),

    %% Pending stack together
    %% Order does not matter here, btw.
    StateWithMorePending =
        State#{pending_consistent_queries => [{query, From2, Fun, CommitIndex},
                                              {query, From, Fun, CommitIndex}]},
    {leader, StateWithMorePending, []}
        = ra_server:handle_leader({consistent_query, From2, Fun}, StateWithPending),


    QueryIndex1 = QueryIndex + 1,
    QueryIndex2 = QueryIndex + 2,
    HeartBeatRpc1 = #heartbeat_rpc{term = Term,
                                   query_index = QueryIndex1,
                                   leader_id = Id},
    HeartBeatRpc2 = #heartbeat_rpc{term = Term,
                                   query_index = QueryIndex2,
                                   leader_id = Id},
    %% Technically, order should not matter here.
    %% In theory these queries may have the same query index
    WaitingQueries = queue:in({QueryIndex2, {query, From, Fun, CommitIndex}},
                              queue:in({QueryIndex1, {query, From2, Fun, CommitIndex}},
                                       queue:new())),

    %% Send heartbeats as soon as cluster changes permitted
    {leader, #{cluster_change_permitted := true,
               queries_waiting_heartbeats := WaitingQueries,
               query_index := QueryIndex2},
    %% There can be more effects.
     [{next_event, info, pipeline_rpcs},
      {send_rpc, N2, HeartBeatRpc2},
      {send_rpc, N3, HeartBeatRpc2},
      {send_rpc, N2, HeartBeatRpc1},
      {send_rpc, N3, HeartBeatRpc1}
      | _]} =
        enable_cluster_change(StateWithMorePending).

leader_consistent_query(_Config) ->
    N2 = ?N2, N3 = ?N3,
    State = base_state(3, ?FUNCTION_NAME),
    #{commit_index := CommitIndex,
      query_index := QueryIndex,
      current_term := Term,
      cfg := #cfg{id = Id}} = State,
    From1 = {self(), make_ref()},
    From2 = {self(), make_ref()},

    Fun = fun(_) -> query_result end,
    Query1 = {query, From1, Fun, CommitIndex},
    Query2 = {query, From2, Fun, CommitIndex},
    QueryIndex1 = QueryIndex + 1,
    QueryIndex2 = QueryIndex1 + 1,
    WaitingQuery = queue:in({QueryIndex1, Query1}, queue:new()),
    WaitingQueries = queue:in({QueryIndex2, Query2}, WaitingQuery),

    HeartBeatRpc1 = #heartbeat_rpc{term = Term,
                                   query_index = QueryIndex1,
                                   leader_id = Id},
    HeartBeatRpc2 = #heartbeat_rpc{term = Term,
                                   query_index = QueryIndex2,
                                   leader_id = Id},

    %% Queue the query and create heatbeat effects
    {leader, #{query_index := QueryIndex1,
               queries_waiting_heartbeats := WaitingQuery} = StateWithQuery,
     [{send_rpc, N2, HeartBeatRpc1},
      {send_rpc, N3, HeartBeatRpc1}]} =
        ra_server:handle_leader({consistent_query, From1, Fun}, State),

    {leader, #{query_index := QueryIndex2,
               queries_waiting_heartbeats := WaitingQueries},
     [{send_rpc, N2, HeartBeatRpc2},
      {send_rpc, N3, HeartBeatRpc2}]} =
        ra_server:handle_leader({consistent_query, From2, Fun}, StateWithQuery).

enable_cluster_change(State0) ->
    {leader, #{cluster_change_permitted := false} = State1, _Effects} =
        ra_server:handle_leader({command, {noop, meta(), 0}}, State0),
    {leader, State, _} = ra_server:handle_leader(written_evt(5, {4, 4}), State1),
    AEReply = {?N2, #append_entries_reply{term = 5, success = true,
                                          next_index = 5,
                                          last_index = 4, last_term = 5}},
    % noop consensus
    {leader, #{cluster_change_permitted := true}, _} =
        ra_server:handle_leader(AEReply, State).

await_condition_heartbeat_dropped(_Config) ->
    State0 = (base_state(3, ?FUNCTION_NAME)),
    State = State0#{condition => #{predicate_fun => fun(_,S) -> {false, S} end}},
    #{current_term := Term,
      query_index := QueryIndex,
      cfg := #cfg{id = Id}} = State,

    Heartbeat = #heartbeat_rpc{term = Term,
                               query_index = QueryIndex,
                               leader_id = Id},
    {await_condition, State, []} =
        ra_server:handle_await_condition(Heartbeat, State),
    %% Term does not matter
    {await_condition, State, []} =
        ra_server:handle_await_condition(Heartbeat#heartbeat_rpc{term = Term + 1},
                                         State),
    {await_condition, State, []} =
        ra_server:handle_await_condition(Heartbeat#heartbeat_rpc{term = Term - 1},
                                         State).

await_condition_heartbeat_reply_dropped(_Config) ->
    State0 = (base_state(3, ?FUNCTION_NAME)),
    State = State0#{condition => #{predicate_fun => fun(_,S) -> {false, S} end}},
    #{current_term := Term,
      query_index := QueryIndex} = State,

    HeartbeatReply = #heartbeat_reply{term = Term,
                                 query_index = QueryIndex},
    {await_condition, State, []} =
        ra_server:handle_await_condition({?N2, HeartbeatReply}, State),
    %% Term does not matter
    {await_condition, State, []} =
        ra_server:handle_await_condition({?N2, HeartbeatReply#heartbeat_reply{term = Term + 1}},
                                         State),
    {await_condition, State, []} =
        ra_server:handle_await_condition({?N2, HeartbeatReply#heartbeat_reply{term = Term - 1}},
                                         State).

receive_snapshot_heartbeat_dropped(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      query_index := QueryIndex,
      cfg := #cfg{id = Id}} = State,

    Heartbeat = #heartbeat_rpc{term = Term,
                               query_index = QueryIndex,
                               leader_id = Id},
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot(Heartbeat, State),
    %% Term does not matter
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot(Heartbeat#heartbeat_rpc{term = Term + 1},
                                          State),
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot(Heartbeat#heartbeat_rpc{term = Term - 1},
                                          State).

receive_snapshot_heartbeat_reply_dropped(_config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      query_index := QueryIndex} = State,

    HeartbeatReply = #heartbeat_reply{term = Term,
                                      query_index = QueryIndex},
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot(HeartbeatReply, State),
    %% Term does not matter
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot(HeartbeatReply#heartbeat_reply{term = Term + 1},
                                          State),
    {receive_snapshot, State, []} =
        ra_server:handle_receive_snapshot(HeartbeatReply#heartbeat_reply{term = Term - 1},
                                          State).

handle_down(_config) ->
    State0 = base_state(3, ?FUNCTION_NAME),
    %% this should  return a next_event effect to commit a command
    Pid = self(),
    {leader, State,
     [{next_event, {command, low, {'$usr', {down, Pid, noproc}, noreply}}}]} =
        ra_server:handle_down(leader, machine, self(), noproc, State0),
    %% this should be ignored as may happen if state machine doesn't demonitor
    %% on state changes
    {follower, State, []} =
        ra_server:handle_down(follower, machine, self(), noproc, State),
    ok.

persist_last_applied_with_unwritten(_Config) ->
    %% only actually persist the last applied index _if_ it is also confirmed
    %% to be written to disk
    N1 = ?N1,
    Init = empty_state(3, n1),
    AER1 = #append_entries_rpc{term = 1, leader_id = N1, prev_log_index = 0,
                               prev_log_term = 0, leader_commit = 1,
                               entries = [entry(1, 1, one)]},
    {follower, #{leader_id := N1,
                 current_term := 1,
                 commit_index := 1,
                 log := Log0,
                 persisted_last_applied := 0,
                 last_applied := 1} = State0, _} =
        ra_server:handle_follower(AER1, Init),
    ?assertMatch({0,_}, ra_log:last_written(Log0)),
    #{persisted_last_applied := 0} = ra_server:persist_last_applied(State0),
    {Log, _} = ra_log:handle_event({written, 1, [1]}, Log0),
    #{persisted_last_applied := 1} =
        ra_server:persist_last_applied(State0#{log => Log}),

    ok.


set_peer_query_index(State, PeerId, QueryIndex) ->
    #{cluster := Cluster} = State,
    #{PeerId := Peer} = Cluster,
    State#{cluster := Cluster#{PeerId => Peer#{query_index => QueryIndex}}}.

set_peer_voter_status(State, PeerId, VoterStatus) ->
    #{cluster := Cluster} = State,
    #{PeerId := Peer} = Cluster,
    State#{cluster := Cluster#{PeerId => Peer#{voter_status => VoterStatus}}}.

leader_heartbeat_reply_lower_term(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      query_index := QueryIndex} = State,
    HeartbeatReply = #heartbeat_reply{term = Term - 1,
                                      query_index = QueryIndex},

    %% Lower term replies are ignored
    ReplyingPeerId = ?N2,
    {leader, State, []} =
        ra_server:handle_leader({ReplyingPeerId, HeartbeatReply}, State),

    %% Ignores query index
    ReplyWithHigherIndex = HeartbeatReply#heartbeat_reply{query_index = QueryIndex + 1},
    {leader, State, []} =
        ra_server:handle_leader({ReplyingPeerId, ReplyWithHigherIndex}, State).

leader_heartbeat_reply_higher_term(_Config) ->
    State = base_state(3, ?FUNCTION_NAME),
    #{current_term := Term,
      query_index := QueryIndex} = State,
    NewTerm = Term + 1,
    HeartbeatReply = #heartbeat_reply{term = NewTerm,
                                      query_index = QueryIndex},
    ReplyingPeerId = ?N2,

    %% Higher term is an error
    StateWithNewTerm = State#{current_term => NewTerm,
                              voted_for => undefined,
                              leader_id => undefined},
    {follower, StateWithNewTerm, []} =
        ra_server:handle_leader({ReplyingPeerId, HeartbeatReply}, State),

    %% Ignores query index
    ReplyWithHigherIndex = HeartbeatReply#heartbeat_reply{query_index = QueryIndex + 1},
    {follower, StateWithNewTerm, []} =
        ra_server:handle_leader({ReplyingPeerId, ReplyWithHigherIndex}, State).

snapshot_sender_exponential_backoff(_Config) ->
    %% Test that snapshot sender failures result in exponential backoff
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    %% Set up N2 with sending_snapshot status (simulating an active snapshot send)
    SnapshotPid = spawn(fun() -> receive stop -> ok end end),
    Peer2 = maps:get(N2, Cluster0),
    Cluster1 = Cluster0#{N2 => Peer2#{status => {sending_snapshot, SnapshotPid, 0}}},
    State1 = State0#{cluster => Cluster1},

    %% Simulate snapshot sender crash (non-normal exit)
    {leader, State2, Effects1} =
        ra_server:handle_down(leader, snapshot_sender, SnapshotPid, crashed, State1),

    %% Should have backoff status with count 1 and timer effect
    #{cluster := #{N2 := #{status := {snapshot_backoff, 1}}}} = State2,
    [{start_snapshot_retry_timer, N2, Delay1}] = Effects1,
    %% First delay should be 5000ms (5000 * 2^0)
    5000 = Delay1,

    %% Simulate second failure - set up sending_snapshot again with count 1
    SnapshotPid2 = spawn(fun() -> receive stop -> ok end end),
    #{cluster := Cluster2} = State2,
    Peer2b = maps:get(N2, Cluster2),
    Cluster3 = Cluster2#{N2 => Peer2b#{status => {sending_snapshot, SnapshotPid2, 1}}},
    State3 = State2#{cluster => Cluster3},

    {leader, State4, Effects2} =
        ra_server:handle_down(leader, snapshot_sender, SnapshotPid2, crashed, State3),

    %% Should have backoff status with count 2
    #{cluster := #{N2 := #{status := {snapshot_backoff, 2}}}} = State4,
    [{start_snapshot_retry_timer, N2, Delay2}] = Effects2,
    %% Second delay should be 10000ms (5000 * 2^1)
    10000 = Delay2,

    %% Simulate third failure
    SnapshotPid3 = spawn(fun() -> receive stop -> ok end end),
    #{cluster := Cluster4} = State4,
    Peer2c = maps:get(N2, Cluster4),
    Cluster5 = Cluster4#{N2 => Peer2c#{status => {sending_snapshot, SnapshotPid3, 2}}},
    State5 = State4#{cluster => Cluster5},

    {leader, State6, Effects3} =
        ra_server:handle_down(leader, snapshot_sender, SnapshotPid3, crashed, State5),

    %% Should have backoff status with count 3
    #{cluster := #{N2 := #{status := {snapshot_backoff, 3}}}} = State6,
    [{start_snapshot_retry_timer, N2, Delay3}] = Effects3,
    %% Third delay should be 20000ms (5000 * 2^2)
    20000 = Delay3,

    %% Verify normal exit doesn't trigger backoff
    SnapshotPid4 = spawn(fun() -> receive stop -> ok end end),
    #{cluster := Cluster6} = State6,
    Peer2d = maps:get(N2, Cluster6),
    Cluster7 = Cluster6#{N2 => Peer2d#{status => {sending_snapshot, SnapshotPid4, 3}}},
    State7 = State6#{cluster => Cluster7},

    {leader, State8, []} =
        ra_server:handle_down(leader, snapshot_sender, SnapshotPid4, normal, State7),

    %% Normal exit should reset status to normal
    #{cluster := #{N2 := #{status := normal}}} = State8,
    ok.

snapshot_sender_up_to_date_finishes_without_retry(_Config) ->
    N2 = ?N2,
    Sender = spawn(fun () -> receive stop -> ok end end),
    try
        State0 = base_state(3, ?FUNCTION_NAME),
        #{cluster := Cluster0} = State0,
        Peer = (maps:get(N2, Cluster0))#{status =>
                                             {sending_snapshot, Sender, 0},
                                         match_index => 1,
                                         next_index => 2},
        State1 = State0#{cluster => Cluster0#{N2 => Peer}},
        Reply = #append_entries_reply{term = 5, success = false,
                                      last_index = 3, next_index = 4,
                                      last_term = 5},
        {leader, State2, _} = ra_server:handle_leader({N2, Reply}, State1),
        {leader, State3, Effects} =
            ra_server:handle_down(leader, snapshot_sender, Sender, normal,
                                  State2),
        ?assertMatch(#{cluster := #{N2 := #{status := normal,
                                            match_index := 3,
                                            next_index := 4}}}, State3),
        ?assertNot(lists:any(fun ({start_snapshot_retry_timer, PeerId, _})
                                   when PeerId == N2 -> true;
                                 (_) -> false
                             end, Effects)),
        {leader, State3, []} =
            ra_server:handle_leader({snapshot_retry_timeout, N2}, State3),
        ok
    after
        exit(Sender, kill)
    end.

snapshot_sender_up_to_date_holds_future_cursor(_Config) ->
    N2 = ?N2,
    Sender = spawn(fun () -> receive stop -> ok end end),
    try
        State0 = base_state(3, ?FUNCTION_NAME),
        #{cluster := Cluster0} = State0,
        Peer = (maps:get(N2, Cluster0))#{status =>
                                             {sending_snapshot, Sender, 0},
                                         match_index => 1,
                                         next_index => 2},
        State1 = State0#{cluster => Cluster0#{N2 => Peer}},
        {State2, []} = ra_server:update_release_cursor(
                         4, some_state,
                         #{condition => [no_snapshot_sends]}, State1),
        meck:expect(ra_log, snapshot_index_term, fun (_) -> {3, 5} end),
        Reply = #append_entries_reply{term = 5, success = false,
                                      last_index = 3, next_index = 4,
                                      last_term = 5},
        {leader, State3, _} = ra_server:handle_leader({N2, Reply}, State2),
        {leader, State4, _} =
            ra_server:handle_down(leader, snapshot_sender, Sender, normal,
                                  State3),
        ?assertMatch(#{pending_release_cursor := {4, _, _},
                       cluster := #{N2 := #{status := normal,
                                             snapshot_catchup := {4, _}}}},
                     State4),
        Ack = #append_entries_reply{term = 5, success = true,
                                    last_index = 4, next_index = 5,
                                    last_term = 5},
        {leader, State5, _} = ra_server:handle_leader({N2, Ack}, State4),
        ?assertNot(maps:is_key(pending_release_cursor, State5)),
        ok
    after
        exit(Sender, kill)
    end.

snapshot_backoff_prevents_immediate_retry(_Config) ->
    %% A peer behind the current snapshot still needs a snapshot on retry.
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    %% Set up N2 with snapshot_backoff status
    Peer2 = maps:get(N2, Cluster0),
    Cluster1 = Cluster0#{N2 => Peer2#{status => {snapshot_backoff, 2},
                                     next_index => 2, match_index => 1}},
    State1 = State0#{cluster => Cluster1},

    %% Handle the retry timeout
    meck:expect(ra_log, snapshot_index_term, fun (_) -> {3, 5} end),
    {leader, State2, Effects} =
        ra_server:handle_leader({snapshot_retry_timeout, N2}, State1),

    %% Status should remain as snapshot_backoff so effect handler can read count
    #{cluster := #{N2 := #{status := {snapshot_backoff, 2}}}} = State2,
    %% Should emit send_snapshot effect
    [{send_snapshot, N2, {_SnapState, _Id, _Term}}] = Effects,

    %% Test that retry timeout for non-backoff peer is ignored
    Cluster2 = Cluster0#{N2 => Peer2#{status => normal}},
    State3 = State0#{cluster => Cluster2},
    {leader, State3, []} =
        ra_server:handle_leader({snapshot_retry_timeout, N2}, State3),

    %% Test that retry timeout for unknown peer is ignored
    UnknownPeer = {unknown, node()},
    {leader, State3, []} =
        ra_server:handle_leader({snapshot_retry_timeout, UnknownPeer}, State3),
    ok.

snapshot_backoff_skips_unneeded_snapshot(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer = (maps:get(N2, Cluster0))#{status => {snapshot_backoff, 2},
                                    match_index => 3,
                                    next_index => 4},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    {leader, State2, Effects} =
        ra_server:handle_leader({snapshot_retry_timeout, N2}, State1),
    ?assertNot(lists:any(fun ({send_snapshot, PeerId, _}) when PeerId == N2 ->
                                 true;
                             (_) -> false
                         end, Effects)),
    ?assertMatch(#{cluster := #{N2 := #{status := normal}}}, State2),
    ok.

snapshot_waiting_for_write_resumes_on_completion(_Config) ->
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    Peer = (maps:get(N2, Cluster0))#{status => {snapshot_backoff, 0},
                                    next_index => 2,
                                    match_index => 1,
                                    snapshot_waiting_for_write => true},
    State1 = State0#{cluster => Cluster0#{N2 => Peer}},
    meck:expect(ra_log, handle_event,
                fun (_, Log) -> {Log, []} end),
    meck:expect(ra_log, snapshot_index_term, fun (_) -> {3, 5} end),
    meck:expect(ra_snapshot, pending, fun (_) -> undefined end),
    Event = {snapshot_written, {3, 5}, [], snapshot, 0, 0},
    {leader, State2, Effects} =
        ra_server:handle_leader({ra_log_event, Event}, State1),
    ?assertMatch(#{cluster := #{N2 := #{status := {snapshot_backoff, 0}}}},
                 State2),
    ?assert(lists:any(fun ({send_snapshot, PeerId, _}) -> PeerId == N2;
                         (_) -> false
                      end, Effects)),
    Error = {snapshot_error, {3, 5}, snapshot, write_failed},
    {leader, _, ErrorEffects} =
        ra_server:handle_leader({ra_log_event, Error}, State1),
    ?assert(lists:any(fun ({send_snapshot, PeerId, _}) -> PeerId == N2;
                         (_) -> false
                      end, ErrorEffects)),
    ok.

snapshot_backoff_reset_on_nodeup(_Config) ->
    %% Test that snapshot_backoff status is reset when node comes back up
    N2 = ?N2,
    State0 = base_state(3, ?FUNCTION_NAME),
    #{cluster := Cluster0} = State0,
    %% Set up N2 with snapshot_backoff status
    Peer2 = maps:get(N2, Cluster0),
    Cluster1 = Cluster0#{N2 => Peer2#{status => {snapshot_backoff, 3},
                                     snapshot_catchup => {3, 0},
                                     snapshot_waiting_for_write => true}},
    State1 = State0#{cluster => Cluster1},

    %% Simulate nodeup for N2's node
    State2 = ra_server:update_disconnected_peers(node(), nodeup, State1),

    %% Peer status should be reset to normal
    #{cluster := #{N2 := #{status := normal}}} = State2,
    ResetPeer = maps:get(N2, maps:get(cluster, State2)),
    ?assertNot(maps:is_key(snapshot_catchup, ResetPeer)),
    ?assertNot(maps:is_key(snapshot_waiting_for_write, ResetPeer)),

    %% Test that disconnected status is also reset
    Cluster2 = Cluster0#{N2 => Peer2#{status => disconnected}},
    State3 = State0#{cluster => Cluster2},
    State4 = ra_server:update_disconnected_peers(node(), nodeup, State3),
    #{cluster := #{N2 := #{status := normal}}} = State4,

    %% Test that nodeup for different node doesn't affect the peer
    Cluster3 = Cluster0#{N2 => Peer2#{status => {snapshot_backoff, 2}}},
    State5 = State0#{cluster => Cluster3},
    State6 = ra_server:update_disconnected_peers(other_node, nodeup, State5),
    #{cluster := #{N2 := #{status := {snapshot_backoff, 2}}}} = State6,
    ok.

snapshot_sender_down_triggers_pending_release_cursor(_Config) ->
    %% Test that when a snapshot sender process exits normally,
    %% pending release cursors with no_snapshot_sends condition are evaluated
    N2 = ?N2,
    State00 = #{cfg := Cfg} = base_state(3, ?FUNCTION_NAME),
    meck:expect(?FUNCTION_NAME, version, fun () -> 1 end),
    State0 = State00#{cfg => Cfg#cfg{machine_versions = [{1, 1}, {0, 0}]}},
    #{cluster := Cluster0} = State0,

    %% Set up N2 with sending_snapshot status
    SnapshotPid = spawn(fun() -> receive stop -> ok end end),
    Peer2 = maps:get(N2, Cluster0),
    Cluster1 = Cluster0#{N2 => Peer2#{status => {sending_snapshot, SnapshotPid, 1}}},
    State1 = State0#{cluster => Cluster1},

    %% Try to update release cursor with no_snapshot_sends condition
    %% Since there's a peer sending snapshot, this should be stashed
    Opts = #{condition => [no_snapshot_sends]},
    {State2, []} = ra_server:update_release_cursor(2, some_state, Opts, State1),
    ?assertMatch(#{pending_release_cursor := {2, some_state, [no_snapshot_sends]}}, State2),

    %% Now simulate the snapshot sender process exiting normally
    {leader, State3, _Effects} =
        ra_server:handle_down(leader, snapshot_sender, SnapshotPid, normal, State2),

    %% The pending release cursor should have been processed
    ?assertNot(maps:is_key(pending_release_cursor, State3)),
    %% Peer status should be normal
    #{cluster := #{N2 := #{status := normal}}} = State3,
    ok.

% %%% helpers

init_servers(ServerIds, Machine) ->
    lists:foldl(
      fun (ServerId, Acc) ->
              Args = #{cluster_name => some_id,
                       id => ServerId,
                       uid => atom_to_binary(element(1, ServerId), utf8),
                       initial_members => ServerIds,
                       log_init_args => #{uid => <<>>},
                       machine => Machine},
              Acc#{ServerId => {follower, ra_server_init(Args), []}}
      end, #{}, ServerIds).

list(L) when is_list(L) -> L;
list(L) -> [L].

entry(Idx, Term, Data) ->
    {Idx, Term, {'$usr', meta(), Data, after_log_append}}.

empty_state(NumServers, Id) ->
    Servers = lists:foldl(fun(N, Acc) ->
                                [{list_to_atom("n" ++ integer_to_list(N)), node()}
                                 | Acc]
                        end, [], lists:seq(1, NumServers)),
    ra_server_init(#{cluster_name => someid,
                     id => {Id, node()},
                     uid => atom_to_binary(Id, utf8),
                     initial_members => Servers,
                     log_init_args => #{uid => <<>>},
                     machine => {simple, fun (E, _) -> E end, <<>>}}). % just keep last applied value

base_state(NumServers, MacMod) ->
    Log0 = lists:foldl(fun(E, L) ->
                               ra_log:append(E, L)
                       end, ra_log:init(#{system_config => ra_system:default_config(),
                                          uid => <<>>}),
                       [{1, 1, usr(<<"hi1">>)},
                        {2, 3, usr(<<"hi2">>)},
                        {3, 5, usr(<<"hi3">>)}]),
    {Log, _} = ra_log:handle_event({written, 5, [{1, 3}]}, Log0),

    Servers = lists:foldl(fun(N, Acc) ->
                                Name = {list_to_atom("n" ++ integer_to_list(N)), node()},
                                Acc#{Name =>
                                     new_peer_with(#{next_index => 4,
                                                     match_index => 3})}
                        end, #{}, lists:seq(1, NumServers)),
    mock_machine(MacMod),
    Cfg = #cfg{id = ?N1,
               uid = <<"n1">>,
               log_id = <<"n1">>,
               metrics_key = n1,
               metrics_labels = #{},
               machine = {machine, MacMod, #{}}, % just keep last applied value
               machine_version = 0,
               machine_versions = [{0, 0}],
               effective_machine_version = 0,
               effective_machine_module = MacMod,
               system_config = ra_system:default_config()
              },
    #{cfg => Cfg,
      leader_id => ?N1,
      cluster => Servers,
      cluster_index_term => {0, 0},
      cluster_change_permitted => true,
      machine_state => <<"hi3">>, % last entry has been applied
      current_term => 5,
      commit_index => 3,
      last_applied => 3,
      log => Log,
      query_index => 0,
      queries_waiting_heartbeats => queue:new(),
      pending_consistent_queries => []}.

mock_machine(Mod) ->
    meck:new(Mod, [non_strict]),
    meck:expect(Mod, init, fun (_) -> init_state end),
    %% just keep the latest command as the state
    meck:expect(Mod, apply, fun (_, Cmd, _) -> {Cmd, ok} end),
    ok.

usr_cmd(Data) ->
    {command, usr(Data)}.

usr(Data) ->
    {'$usr', meta(), Data, after_log_append}.

meta() ->
    #{from => {self(), make_ref()},
      ts => os:system_time(millisecond)}.

dump(T) ->
    ct:pal("DUMP: ~p", [T]),
    T.

new_peer() ->
    #{next_index => 1,
      match_index => 0,
      query_index => 0,
      commit_index_sent => 0,
      status => normal}.

new_peer_with(Map) ->
    maps:merge(new_peer(), Map).

snap_meta(Idx, Term) ->
    snap_meta(Idx, Term, #{}).

snap_meta(Idx, Term, Cluster) ->
    #{index => Idx,
      term => Term,
      cluster => dehydrate_cluster(Cluster),
      machine_version => 0}.

dehydrate_cluster(Cluster) ->
    maps:map(fun(_, V) ->
                     maps:with([voter_status], V)
             end, Cluster).

