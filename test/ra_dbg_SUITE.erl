%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2017-2025 Broadcom. All Rights Reserved. The term Broadcom refers to Broadcom Inc. and/or its subsidiaries.
%%
-module(ra_dbg_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-include_lib("eunit/include/eunit.hrl").

-define(IDMFA, {ra_lib, id, []}).
all() ->
  [
    {group, tests}
  ].

groups() ->
  [
    {tests, [], all_tests()}
  ].

all_tests() ->
  [
    replay,
    filter_entry_duplicate,
    wal2list_stops_at_a_partial_record
  ].

init_per_suite(Config) ->
  Config.

end_per_suite(_Config) ->
  ok.

init_per_testcase(TestCase, Config) ->
    application:load(ra),
    Group = proplists:get_value(name, proplists:get_value(tc_group_properties, Config)),
    WorkDirectory = proplists:get_value(priv_dir, Config),
    ok = application:set_env(ra, data_dir, filename:join(WorkDirectory, atom_to_list(Group) ++ "-" ++ atom_to_list(TestCase))),
    Config.

end_per_testcase(_TestCase, _Config) ->
  application:stop(ra),
  ok.

replay(_Config) ->
  {Config, FinalState} = execute_state_machine(),
  WalFile = wal_file(),

  InitialState = ra_fifo:init(Config),
  Pid = spawn(?MODULE, report, [self(), 0]),
  %% check final state and replayed state are the same
  FinalState = ra_dbg:replay_log(WalFile, ra_fifo, InitialState,
                                 fun (_State, _Effects) ->
                                         Pid ! command_applied
                                 end),
  %% make sure the callback function has been called correctly
  Count = receive
            X -> X
          after 10000 ->
      timeout
          end,
  5 = Count,
  ok.

filter_entry_duplicate(_Config) ->
    execute_state_machine(),
    WalFile = wal_file(),

    WalInReverseOrder = ra_log_wal:wal2list(WalFile),
    Wal = lists:reverse(WalInReverseOrder),
    Wal = ra_dbg:filter_duplicate_entries(lists:append(WalInReverseOrder, WalInReverseOrder)),
    ok.

%% A WAL file that ends inside a record, as when the WAL stopped while writing
%% it: wal2list returns the records before it, as recovery does.
wal2list_stops_at_a_partial_record(_Config) ->
    execute_state_machine(),
    application:stop(ra),
    WalFile = wal_file(),
    {ok, Bin} = file:read_file(WalFile),
    [_Last | Earlier] = Full = ra_log_wal:wal2list(WalFile),
    Copy = WalFile ++ ".partial",
    Earlier = cut_in_last_record(Bin, byte_size(Bin) - 1, length(Full), Copy),
    ok.

%% The file cut one byte shorter each time, until it ends inside its last
%% record.
cut_in_last_record(Bin, Len, N, Copy) ->
    ok = file:write_file(Copy, binary:part(Bin, 0, Len)),
    case ra_log_wal:wal2list(Copy) of
        L when length(L) < N -> L;
        _ -> cut_in_last_record(Bin, Len - 1, N, Copy)
    end.

execute_state_machine() ->
  %% creating a new WAL file with ra_fifo
  [Srv] = Nodes = [{ra_dbg, node()}],
  ClusterId = ra_dbg,
  Config = #{name => ClusterId,
             machine_version => 0},
  Machine = {module, ra_fifo, Config},
  ra:start(),
  {ok, _, _} = ra:start_cluster(default, ClusterId, Machine, Nodes),

  {ok, _, _} = ra:process_command(Srv, {enqueue, self(), 1, <<"1">>}),
  {ok, _, _} = ra:process_command(Srv, {enqueue, self(), 2, <<"2">>}),
  {ok, _, _} = ra:process_command(Srv, {enqueue, self(), 3, <<"3">>}),

  ConsumerId = {<<"ctag1">>, self()},
  {ok, {dequeue, {MsgId, _}}, _} = ra:process_command(Srv, {checkout, {dequeue, unsettled}, ConsumerId}),

  {ok, _, _} = ra:process_command(Srv, {settle, [MsgId], ConsumerId}),
  {ok, FinalState, _} = ra:consistent_query(Srv, ?IDMFA),
  {Config, FinalState}.

wal_file() ->
  {ok, RaDataDir} = application:get_env(ra, data_dir),
  filename:join([RaDataDir, node(), "0000000000000001.wal"]).

report(Pid, Count) ->
  receive
    _ ->
      report(Pid, Count + 1)
  after 1000 ->
    Pid ! Count
  end.
