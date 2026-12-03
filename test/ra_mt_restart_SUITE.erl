%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% A server deletes the mem table entries the segment writer flushed through
%% ra_log_ets, asynchronously (ra_log_ets:execute_delete/3, a cast). If the
%% server exits before ra_log_ets runs that delete, its next incarnation reads
%% the mem table's indexes from the ETS table (ra_log_ets:mem_table_please/3,
%% ra_mt:init/2) while the entries are still there. The delete then runs: the
%% mem table claims indexes its table no longer holds, and the first read of
%% one of them exits with {badmatch, []} in ra_mt:lookup/2.
-module(ra_mt_restart_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

all() ->
    [restart_before_flushed_entries_are_deleted].

init_per_testcase(TestCase, Config) ->
    Dir = filename:join(?config(priv_dir, Config), TestCase),
    {ok, _} = ra:start_in(Dir),
    Config.

end_per_testcase(_TestCase, _Config) ->
    application:stop(ra),
    ok.

restart_before_flushed_entries_are_deleted(_Config) ->
    #{names := #{log_ets := LogEts, wal := Wal}} = ra_system:fetch(default),
    Leader = {mt_restart_1, node()},
    {ok, [Leader], []} = ra:start_cluster(default, [conf(Leader, [Leader])]),
    [{ok, _, _} = ra:process_command(Leader, 1) || _ <- lists:seq(1, 5)],
    %% ra_log_ets holds the delete the server asks for once the segment
    %% writer has flushed its entries
    ok = sys:suspend(LogEts),
    ok = ra_log_wal:force_roll_over(Wal),
    ok = await(fun() -> message_queue_len(LogEts) > 0 end),
    %% the server exits before the delete runs, and is restarted: it has read
    %% its mem table (it leads again), or it waits for ra_log_ets to give it
    Old = whereis(mt_restart_1),
    exit(Old, kill),
    ok = await(fun() ->
                       case whereis(mt_restart_1) of
                           New when is_pid(New), New =/= Old ->
                               (leads(mt_restart_1) andalso in_loop(New))
                                   orelse asks_log_ets(New);
                           _ ->
                               false
                       end
               end),
    Pid = whereis(mt_restart_1),
    Ref = erlang:monitor(process, Pid),
    %% the delete runs
    ok = sys:resume(LogEts),
    ok = await(fun() -> message_queue_len(LogEts) == 0 andalso leads(mt_restart_1) end),
    %% a new member makes the leader read its log from the start
    Follower = {mt_restart_2, node()},
    {ok, _, _} = ra:add_member(Leader, Follower),
    ok = ra:start_server(default, conf(Follower, [Leader, Follower])),
    ok = await(fun() ->
                       case ra:local_query(Follower, fun(S) -> S end) of
                           {ok, {_, 5}, _} -> true;
                           _ -> false
                       end
               end),
    receive
        {'DOWN', Ref, process, Pid, Reason} -> ct:fail({leader_exited, Reason})
    after 0 -> ok
    end.

conf({Name, _} = Id, Ids) ->
    UId = atom_to_binary(Name),
    #{id => Id,
      uid => UId,
      cluster_name => mt_restart,
      machine => {simple, fun erlang:'+'/2, 0},
      initial_members => Ids,
      log_init_args => #{uid => UId}}.

leads(Name) ->
    case ets:lookup(ra_state, Name) of
        [{_, leader, _}] -> true;
        _ -> false
    end.

%% past its init (the ra_state row of the killed server says leader too)
in_loop(Pid) ->
    {current_function, {M, _, _}} = process_info(Pid, current_function),
    M =:= gen_statem.

asks_log_ets(Pid) ->
    {current_stacktrace, Stack} = process_info(Pid, current_stacktrace),
    lists:keymember(ra_log_ets, 1, Stack).

message_queue_len(Name) ->
    {message_queue_len, N} = process_info(whereis(Name), message_queue_len),
    N.

await(Fun) ->
    await(Fun, 100).

await(Fun, 0) ->
    ct:fail({condition_not_met, Fun});
await(Fun, Attempts) ->
    case Fun() of
        true -> ok;
        false -> timer:sleep(100), await(Fun, Attempts - 1)
    end.
