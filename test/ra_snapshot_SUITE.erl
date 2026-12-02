%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2017-2025 Broadcom. All Rights Reserved. The term Broadcom refers to Broadcom Inc. and/or its subsidiaries.
%%
-module(ra_snapshot_SUITE).

-compile(nowarn_export_all).
-compile(export_all).

-export([
         ]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").
-include("src/ra.hrl").

-define(MACMOD, ?MODULE).

-define(MAGIC, "RASN").
-define(VERSION, 1).

%% Indexes file format constants
-define(IDX_MAGIC, "RASI").
-define(IDX_VERSION, 1).
%%%===================================================================
%%% Common Test callbacks
%%%===================================================================

all() ->
    [
     {group, tests}
    ].


all_tests() ->
    [init_empty,
     init_multi,
     take_snapshot,
     take_snapshot_crash,
     take_snapshot_with_ra_seq_live_indexes,
     init_recover,
     init_recover_voter_status,
     init_recover_multi_corrupt,
     init_recover_corrupt,
     read_snapshot,
     accept_snapshot,
     abort_accept,
     accept_receives_snapshot_written_with_higher_index,
     accept_receives_snapshot_written_with_higher_index_2,
     %% indexes format tests
     write_and_read_indexes,
     indexes_invalid_version,
     indexes_checksum_error,
     indexes_backward_compat,
     %% corrupt indexes recovery
     init_recover_corrupt_indexes,
     init_recover_missing_indexes,
     init_recover_missing_indexes_no_live_indexes_callback,
     empty_live_indexes_are_written,
     live_indexes_written_when_prepare_changes_state,
     promote_checkpoint_missing_indexes,
     promote_checkpoint_corrupt_indexes,
     %% recovery checkpoint tests
     recovery_checkpoint_write_and_recover,
     recovery_checkpoint_deleted_when_snapshot_overtakes,
     recovery_checkpoint_corrupt_fallback,
     checkpoint_complete_does_not_clobber_pending_snapshot
    ].

groups() ->
    [
     {tests, [], all_tests()}
    ].

init_per_suite(Config) ->
    Config.

end_per_suite(_Config) ->
    ok.

init_per_group(_Group, Config) ->
    Config.

end_per_group(_Group, _Config) ->
    ok.

init_per_testcase(TestCase, Config) ->
    ok = ra_snapshot:init_ets(),
    SnapDir = filename:join([?config(priv_dir, Config),
                             TestCase, "snapshots"]),
    CheckpointDir = filename:join([?config(priv_dir, Config),
                                   TestCase, "checkpoints"]),
    RecoveryCheckpointDir = filename:join([?config(priv_dir, Config),
                                           TestCase, "recovery_checkpoint"]),
    ok = ra_lib:make_dir(SnapDir),
    ok = ra_lib:make_dir(CheckpointDir),
    ok = ra_lib:make_dir(RecoveryCheckpointDir),
    [{uid, ra_lib:to_binary(TestCase)},
     {snap_dir, SnapDir},
     {checkpoint_dir, CheckpointDir},
     {recovery_checkpoint_dir, RecoveryCheckpointDir},
     {max_checkpoints, ?DEFAULT_MAX_CHECKPOINTS} | Config].

end_per_testcase(_TestCase, _Config) ->
    ok.

%%%===================================================================
%%% Test cases
%%%===================================================================

init_empty(Config) ->
    UId = ?config(uid, Config),
    State = init_state(Config),
    %% no pending, no current
    undefined = ra_snapshot:current(State),
    undefined = ra_snapshot:pending(State),
    undefined = ra_snapshot:last_index_for(UId),
    {error, no_current_snapshot} = ra_snapshot:recover(State),
    ok.

take_snapshot(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    MacState = ?FUNCTION_NAME,
    {State1, [{bg_work, Fun, _}]} =
         ra_snapshot:begin_snapshot(Meta, ?MACMOD,MacState, snapshot, State0),
    undefined = ra_snapshot:current(State1),
    Fun(),
    {{55, 2}, snapshot} = ra_snapshot:pending(State1),
    receive
        {ra_log_event,
         {snapshot_written, {55, 2} = IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            State = ra_snapshot:complete_snapshot(IdxTerm, snapshot,
                                                  Indexes, SnapshotSize, State1),
            undefined = ra_snapshot:pending(State),
            {55, 2} = ra_snapshot:current(State),
            55 = ra_snapshot:last_index_for(UId),
            ok
    after 1000 ->
              error(snapshot_event_timeout)
    end,
    ok.

take_snapshot_crash(Config) ->
    UId = ?config(uid, Config),
    SnapDir = ?config(snap_dir, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    MacState = ?FUNCTION_NAME,
    {State1, [{bg_work, _Fun, ErrFun}]} =
         ra_snapshot:begin_snapshot(Meta, ?MACMOD, MacState, snapshot, State0),
    ErrFun({error, blah}),
    undefined = ra_snapshot:current(State1),
    {{55, 2}, snapshot}  = ra_snapshot:pending(State1),
    receive
        {ra_log_event, {snapshot_error, {55, 2} = IdxTerm, snapshot, Err}} ->
            State = ra_snapshot:handle_error(IdxTerm, Err, State1),
            undefined = ra_snapshot:pending(State),
            undefined = ra_snapshot:current(State),
            undefined = ra_snapshot:last_index_for(UId),

            %% assert there are no snapshots now
            ?assertEqual([], filelib:wildcard(filename:join(SnapDir, "*"))),
            ok
    after 10 ->
              ct:fail("no log event")
    end,

    %% if the snapshot process crashed we just have to consider the
    %% snapshot as faulty and clear it up

    ok.

%% Test that ra_machine:live_indexes/2 correctly handles the {ra_seq, Seq}
%% return type from the machine callback, allowing machines to return
%% pre-built ra_seq structures for efficiency.
take_snapshot_with_ra_seq_live_indexes(Config) ->
    UId = ?config(uid, Config),
    SnapDir = ?config(snap_dir, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    MacState = ?FUNCTION_NAME,
    %% Create a mock machine module that returns {ra_seq, Seq}
    MockMod = ra_seq_test_machine,
    meck:new(MockMod, [non_strict]),
    meck:expect(MockMod, version, fun () -> 1 end),
    meck:expect(MockMod, which_module, fun (_) -> MockMod end),
    %% Return a pre-built ra_seq with ranges - this is the key test
    %% The machine returns {ra_seq, Seq} to indicate it's already in ra_seq format
    ExpectedSeq = [{10, 20}, 5, 3, 1],  %% ra_seq with a range and individual indexes
    meck:expect(MockMod, live_indexes, fun (_) -> {ra_seq, ExpectedSeq} end),
    try
        {State1, [{bg_work, Fun, _}]} =
             ra_snapshot:begin_snapshot(Meta, MockMod, MacState, snapshot, State0),
        undefined = ra_snapshot:current(State1),
        Fun(),
        {{55, 2}, snapshot} = ra_snapshot:pending(State1),
        receive
            {ra_log_event,
             {snapshot_written, {55, 2} = IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
                %% Verify the indexes were correctly processed
                ?assertEqual(ExpectedSeq, Indexes),
                State = ra_snapshot:complete_snapshot(IdxTerm, snapshot,
                                                      Indexes, SnapshotSize, State1),
                undefined = ra_snapshot:pending(State),
                {55, 2} = ra_snapshot:current(State),
                55 = ra_snapshot:last_index_for(UId),
                %% Verify the indexes file was written correctly
                SnapSubDir = <<(ra_lib:zpad_hex(2))/binary,
                               "_",
                               (ra_lib:zpad_hex(55))/binary>>,
                IndexFile = filename:join([SnapDir,
                                          SnapSubDir,
                                          <<"indexes">>]),
                {ok, ReadIndexes} = ra_snapshot:indexes(
                                      filename:dirname(IndexFile)),
                ?assertEqual(ExpectedSeq, ReadIndexes),
                ok
        after 1000 ->
                  error(snapshot_event_timeout)
        end
    after
        meck:unload(MockMod)
    end,
    ok.

init_recover(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    {State1, [{bg_work, Fun, _}]} =
         ra_snapshot:begin_snapshot(Meta, ?MACMOD, ?FUNCTION_NAME, snapshot, State0),
    Fun(),
    receive
        {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            _ = ra_snapshot:complete_snapshot(IdxTerm, snapshot,
                                              Indexes, SnapshotSize, State1),
            ok
    after 1000 ->
              error(snapshot_event_timeout)
    end,

    %% open a new snapshot state to simulate a restart
    Recover = init_state(Config),
    %% ensure last snapshot is recovered
    %% it also needs to be validated as could have crashed mid write
    undefined = ra_snapshot:pending(Recover),
    {55, 2} = ra_snapshot:current(Recover),
    55 = ra_snapshot:last_index_for(UId),

    %% recover the meta data and machine state
    {ok, Meta, ?FUNCTION_NAME} = ra_snapshot:recover(Recover),
    ok.

init_recover_voter_status(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, #{node() => #{voter_status => test}}),
    {State1, [{bg_work, Fun, _}]} =
         ra_snapshot:begin_snapshot(Meta, ?MACMOD, ?FUNCTION_NAME, snapshot, State0),
    Fun(),
    receive
        {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            _ = ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State1),
            ok
    after 1000 ->
              error(snapshot_event_timeout)
    end,

    %% open a new snapshot state to simulate a restart
    Recover = init_state(Config),
    %% ensure last snapshot is recovered
    %% it also needs to be validated as could have crashed mid write
    undefined = ra_snapshot:pending(Recover),
    {55, 2} = ra_snapshot:current(Recover),
    55 = ra_snapshot:last_index_for(UId),

    %% recover the meta data and machine state
    {ok, Meta, ?FUNCTION_NAME} = ra_snapshot:recover(Recover),
    ok.

init_multi(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    Meta1 = meta(55, 2, [node()]),
    Meta2 = meta(165, 2, [node()]),
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(Meta1, ?MACMOD, ?FUNCTION_NAME,
                                   snapshot, State0),
    %% simulate ra worker execution
    Fun(),
    receive
        {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            State2 = ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State1),
            {State3, [{bg_work, Fun2, _}]} =
                ra_snapshot:begin_snapshot(Meta2, ?MACMOD, ?FUNCTION_NAME,
                                           snapshot, State2),
            {{165, 2}, snapshot} = ra_snapshot:pending(State3),
            {55, 2} = ra_snapshot:current(State3),
            55 = ra_snapshot:last_index_for(UId),
            Fun2(),
            receive
                {ra_log_event, _} ->
                    %% don't complete snapshot
                    ok
            after 1000 ->
                      error(snapshot_event_timeout)
            end
    after 1000 ->
              error(snapshot_event_timeout)
    end,

    %% open a new snapshot state to simulate a restart
    Recover = init_state(Config),
    %% ensure last snapshot is recovered
    %% it also needs to be validated as could have crashed mid write
    undefined = ra_snapshot:pending(Recover),
    {165, 2} = ra_snapshot:current(Recover),
    165 = ra_snapshot:last_index_for(UId),

    %% recover the meta data and machine state
    {ok, Meta2, ?FUNCTION_NAME} = ra_snapshot:recover(Recover),
    ok.

init_recover_multi_corrupt(Config) ->
    UId = ?config(uid, Config),
    SnapsDir = ?config(snap_dir, Config),
    State0 = init_state(Config),
    Meta1 = meta(55, 2, [node()]),
    Meta2 = meta(165, 2, [node()]),
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(Meta1, ?MACMOD, ?FUNCTION_NAME,
                                   snapshot, State0),
    Fun(),
    receive
        {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            State2 = ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State1),
            {State3, [{bg_work, Fun2, _}]} =
                ra_snapshot:begin_snapshot(Meta2, ?MACMOD, ?FUNCTION_NAME,
                                           snapshot, State2),
            {{165, 2}, snapshot} = ra_snapshot:pending(State3),
            {55, 2} = ra_snapshot:current(State3),
            55 = ra_snapshot:last_index_for(UId),
            Fun2(),
            receive
                {ra_log_event, _} ->
                    %% don't complete snapshot
                    ok
            after 1000 ->
                      error(snapshot_event_timeout)
            end
    after 1000 ->
              error(snapshot_event_timeout)
    end,
    %% corrupt the latest snapshot
    Corrupt = filename:join(SnapsDir,
                            <<(ra_lib:zpad_hex(2))/binary,
                              "_",
                              (ra_lib:zpad_hex(165))/binary>>),
    ok = file:delete(filename:join(Corrupt, "snapshot.dat")),

    %% open a new snapshot state to simulate a restart
    Recover = init_state(Config),
    %% ensure last snapshot is recovered
    %% it also needs to be validated as could have crashed mid write
    undefined = ra_snapshot:pending(Recover),
    {55, 2} = ra_snapshot:current(Recover),
    55 = ra_snapshot:last_index_for(UId),
    false = filelib:is_dir(Corrupt),

    %% recover the meta data and machine state
    {ok, Meta1, ?FUNCTION_NAME} = ra_snapshot:recover(Recover),
    ok.

init_recover_corrupt(Config) ->
    %% recovery should skip corrupt snapshots,
    %% e.g. empty snapshot directories
    UId = ?config(uid, Config),
    Meta = meta(55, 2, [node()]),
    SnapsDir = ?config(snap_dir, Config),
    State0 = init_state(Config),
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(Meta, ?MACMOD, ?FUNCTION_NAME,
                                   snapshot, State0),
    Fun(),
    _ = receive
                 {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
                     ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State1)
             after 1000 ->
                       error(snapshot_event_timeout)
             end,

    %% delete the snapshot file but leave the current directory
    Corrupt = filename:join(SnapsDir,
                            <<(ra_lib:zpad_hex(2))/binary,
                              "_",
                              (ra_lib:zpad_hex(55))/binary>>),
    ok = file:delete(filename:join(Corrupt, "snapshot.dat")),

    %% clear out ets table
    ets:delete_all_objects(ra_log_snapshot_state),
    %% open a new snapshot state to simulate a restart
    Recover = init_state(Config),
    %% ensure the corrupt snapshot isn't recovered
    undefined = ra_snapshot:pending(Recover),
    undefined = ra_snapshot:current(Recover),
    undefined = ra_snapshot:last_index_for(UId),
    %% corrupt dir should be cleared up
    false = filelib:is_dir(Corrupt),
    ok.

read_snapshot(Config) ->
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    MacRef = crypto:strong_rand_bytes(1024 * 4),
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(Meta, ?MACMOD, MacRef, snapshot, State0),
    Fun(),
    State = receive
                {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
                    ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State1)
            after 1000 ->
                      error(snapshot_event_timeout)
            end,
    Context = #{},

    {ok, Meta, InitChunkState} = ra_snapshot:begin_read(State, Context),

    <<_:32/integer, Data/binary>> = read_all_chunks(InitChunkState, State, 1024, <<>>),
    ?assertEqual(MacRef, binary_to_term(Data)),

    ok.

read_all_chunks(ChunkState, State, Size, Acc) ->
    case ra_snapshot:read_chunk(ChunkState, Size, State) of
        {ok, Chunk, {next, ChunkState1}} ->
            read_all_chunks(ChunkState1, State, Size, <<Acc/binary, Chunk/binary>>);
        {ok, Chunk, last} ->
            <<Acc/binary, Chunk/binary>>
    end.

accept_snapshot(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    MetaBin = term_to_binary(Meta),
    MacRef = crypto:strong_rand_bytes(1024 * 4),
    MacBin = term_to_binary(MacRef),
    Crc = erlang:crc32([<<(size(MetaBin)):32/unsigned>>,
                        MetaBin,
                        MacBin]),
    %% split into 1024 max byte chunks
    <<A:1024/binary,
      B:1024/binary,
      C:1024/binary,
      D:1024/binary,
      E/binary>> = <<Crc:32/integer, MacBin/binary>>,

    undefined = ra_snapshot:accepting(State0),
    {ok, S1} = ra_snapshot:begin_accept(Meta, State0),
    {55, 2} = ra_snapshot:accepting(S1),
    S2 = ra_snapshot:accept_chunk(A, 1, S1),
    S3 = ra_snapshot:accept_chunk(B, 2, S2),
    S4 = ra_snapshot:accept_chunk(C, 3, S3),
    S5 = ra_snapshot:accept_chunk(D, 4, S4),
    Machine = {machine, ?MODULE, #{}},
    {S,_, _, _}  = ra_snapshot:complete_accept(E, 5, Machine, S5),

    undefined = ra_snapshot:accepting(S),
    undefined = ra_snapshot:pending(S),
    {55, 2} = ra_snapshot:current(S),
    55 = ra_snapshot:last_index_for(UId),
    ok.

abort_accept(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    MacRef = crypto:strong_rand_bytes(1024 * 4),
    MacBin = term_to_binary(MacRef),
    %% split into 1024 max byte chunks
    <<A:1024/binary,
      B:1024/binary,
      _:1024/binary,
      _:1024/binary,
      _/binary>> = MacBin,

    undefined = ra_snapshot:accepting(State0),
    {ok, S1} = ra_snapshot:begin_accept(Meta, State0),
    {55, 2} = ra_snapshot:accepting(S1),
    S2 = ra_snapshot:accept_chunk(A, 1, S1),
    S3 = ra_snapshot:accept_chunk(B, 2, S2),
    S = ra_snapshot:abort_accept(S3),
    undefined = ra_snapshot:accepting(S),
    undefined = ra_snapshot:pending(S),
    undefined = ra_snapshot:current(S),
    undefined = ra_snapshot:last_index_for(UId),
    ok.

accept_receives_snapshot_written_with_higher_index(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    MetaLow = meta(55, 2, [node()]),
    MetaHigh = meta(165, 2, [node()]),
    MetaRemoteBin = term_to_binary(MetaHigh),
    %% begin a local snapshot
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(MetaLow, ?MACMOD, ?FUNCTION_NAME, snapshot, State0),
    Fun(),
    MacRef = crypto:strong_rand_bytes(1024),
    MacBin = term_to_binary(MacRef),
    Crc = erlang:crc32([<<(size(MetaRemoteBin)):32/unsigned>>,
                        MetaRemoteBin,
                        MacBin]),
    %% split into 1024 max byte chunks
    <<A:1024/binary,
      B/binary>> = <<Crc:32/integer, MacBin/binary>>,

    %% then begin an accept for a higher index
    {ok, State2} = ra_snapshot:begin_accept(MetaHigh, State1),
    {165, 2} = ra_snapshot:accepting(State2),
    State3 = ra_snapshot:accept_chunk(A, 1, State2),

    %% then the snapshot written event is received
    receive
        {ra_log_event, {snapshot_written, {55, 2} = IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            State4 = ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State3),
            undefined = ra_snapshot:pending(State4),
            {55, 2} = ra_snapshot:current(State4),
            55 = ra_snapshot:last_index_for(UId),
            %% then accept the last chunk
            Machine = {machine, ?MODULE, #{}},
            {State, _, _, _} = ra_snapshot:complete_accept(B, 2, Machine, State4),
            undefined = ra_snapshot:accepting(State),
            {165, 2} = ra_snapshot:current(State),
            ok
    after 1000 ->
              error(snapshot_event_timeout)
    end,
    ok.

accept_receives_snapshot_written_with_higher_index_2(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),
    MetaLow = meta(55, 2, [node()]),
    MetaHigh = meta(165, 2, [node()]),
    %% begin a local snapshot
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(MetaLow, ?MACMOD, ?FUNCTION_NAME,
                                   snapshot, State0),
    Fun(),
    MacState = crypto:strong_rand_bytes(1024),
    MetaBin = term_to_binary(MetaHigh),
    IOVec = term_to_iovec(MacState),
    Data = [<<(size(MetaBin)):32/unsigned>>, MetaBin | IOVec],
    Checksum = erlang:crc32(Data),
    MacBin = iolist_to_binary([<<?MAGIC,
                                    ?VERSION:8/unsigned,
                                    Checksum:32/integer>>,Data]),
    %% split into 1024 max byte chunks
    <<A:1024/binary,
      B/binary>> = MacBin,

    %% then begin an accept for a higher index
    {ok, State2} = ra_snapshot:begin_accept(MetaHigh, State1),
    {165, 2} = ra_snapshot:accepting(State2),
    State3 = ra_snapshot:accept_chunk(A, 1, State2),
    {165, 2} = ra_snapshot:accepting(State3),

    {State4, _, _, _} = ra_snapshot:complete_accept(B, 2, {machine, ?MODULE, #{}},
                                                    State3),
    undefined = ra_snapshot:accepting(State4),
    {165, 2} = ra_snapshot:current(State4),
    undefined = ra_snapshot:pending(State4),
    %% then the snapshot written event is received after the higher index
    %% has been received
    receive
        {ra_log_event, {snapshot_written, {55, 2} = IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            State5 = ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State4),
            undefined = ra_snapshot:pending(State5),
            {165, 2} = ra_snapshot:current(State5),
            165 = ra_snapshot:last_index_for(UId),
            %% then accept the last chunk
            ok
    after 1000 ->
              error(snapshot_event_timeout)
    end,
    ok.

%% Test that write_indexes and indexes work correctly with the new format
write_and_read_indexes(Config) ->
    SnapDir = ?config(snap_dir, Config),
    TestDir = filename:join(SnapDir, "test_indexes"),
    ok = ra_lib:make_dir(TestDir),

    %% Test with a sample indexes data structure
    Indexes = ra_seq:from_list([1, 2, 3, 5, 8, 13, 21]),

    %% Write indexes
    ok = ra_snapshot:write_indexes(TestDir, Indexes),

    %% Read and verify
    {ok, ReadIndexes} = ra_snapshot:indexes(TestDir),
    ?assertEqual(Indexes, ReadIndexes),

    %% Verify the file format manually
    File = filename:join(TestDir, <<"indexes">>),
    {ok, Bin} = file:read_file(File),
    <<?IDX_MAGIC, ?IDX_VERSION:8/unsigned, Crc:32/unsigned, Data/binary>> = Bin,
    ?assertEqual(Crc, erlang:crc32(Data)),
    ?assertEqual(Indexes, binary_to_term(Data)),
    ok.

%% Test that indexes/1 returns error for invalid version
indexes_invalid_version(Config) ->
    SnapDir = ?config(snap_dir, Config),
    TestDir = filename:join(SnapDir, "test_invalid_version"),
    ok = ra_lib:make_dir(TestDir),

    %% Write a file with invalid version (99)
    Indexes = ra_seq:from_list([1, 2, 3]),
    Data = term_to_binary(Indexes),
    Crc = erlang:crc32(Data),
    InvalidVersion = 99,
    File = filename:join(TestDir, <<"indexes">>),
    ok = file:write_file(File, [<<?IDX_MAGIC,
                                   InvalidVersion:8/unsigned,
                                   Crc:32/unsigned>>,
                                 Data]),

    %% Should return invalid_version error
    ?assertEqual({error, {invalid_version, InvalidVersion}},
                 ra_snapshot:indexes(TestDir)),
    ok.

%% Test that indexes/1 returns error for checksum mismatch
indexes_checksum_error(Config) ->
    SnapDir = ?config(snap_dir, Config),
    TestDir = filename:join(SnapDir, "test_checksum_error"),
    ok = ra_lib:make_dir(TestDir),

    %% Write a file with wrong checksum
    Indexes = ra_seq:from_list([1, 2, 3]),
    Data = term_to_binary(Indexes),
    WrongCrc = 12345678,  %% intentionally wrong
    File = filename:join(TestDir, <<"indexes">>),
    ok = file:write_file(File, [<<?IDX_MAGIC,
                                   ?IDX_VERSION:8/unsigned,
                                   WrongCrc:32/unsigned>>,
                                 Data]),

    %% Should return checksum_error
    ?assertEqual({error, checksum_error}, ra_snapshot:indexes(TestDir)),
    ok.

%% Test backward compatibility with old format (plain term_to_binary)
indexes_backward_compat(Config) ->
    SnapDir = ?config(snap_dir, Config),
    TestDir = filename:join(SnapDir, "test_backward_compat"),
    ok = ra_lib:make_dir(TestDir),

    %% Write a file in old format (plain term_to_binary, no header)
    Indexes = ra_seq:from_list([1, 2, 3, 5, 8]),
    File = filename:join(TestDir, <<"indexes">>),
    ok = file:write_file(File, term_to_binary(Indexes)),

    %% Should still be able to read it
    {ok, ReadIndexes} = ra_snapshot:indexes(TestDir),
    ?assertEqual(Indexes, ReadIndexes),
    ok.

init_recover_corrupt_indexes(Config) ->
    UId = ?config(uid, Config),
    SnapDir = ?config(snap_dir, Config),
    State0 = init_state(Config),
    Meta = meta(55, 2, [node()]),
    MacState = {state, [5, 10, 15]},
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(
          Meta, ?MACMOD, MacState, snapshot, State0),
    Fun(),
    receive
        {ra_log_event,
         {snapshot_written, {55, 2} = IdxTerm,
          Indexes, snapshot, SnapshotSize, _}} ->
            _ = ra_snapshot:complete_snapshot(
                  IdxTerm, snapshot, Indexes, SnapshotSize, State1)
    after 1000 ->
              error(snapshot_event_timeout)
    end,
    SnapSubDir = <<(ra_lib:zpad_hex(2))/binary,
                   "_",
                   (ra_lib:zpad_hex(55))/binary>>,
    SnapSubPath = filename:join(SnapDir, SnapSubDir),
    ExpectedIndexes = [15, 10, 5],
    ok = ra_snapshot:write_indexes(
           SnapSubPath, ExpectedIndexes),
    IndexFile = filename:join(SnapSubPath,
                              <<"indexes">>),
    true = filelib:is_file(IndexFile),
    ok = file:write_file(IndexFile, <<"garbage">>),
    MockMod = ra_corrupt_idx_test_machine,
    meck:new(MockMod, [non_strict]),
    meck:expect(MockMod, version, fun () -> 1 end),
    meck:expect(MockMod, which_module,
                fun (_) -> MockMod end),
    meck:expect(MockMod, live_indexes,
                fun ({state, Idxs}) -> Idxs end),
    Machine = {machine, MockMod, #{}},
    try
        State = init_state(Config, Machine),
        {55, 2} = ra_snapshot:current(State),
        55 = ra_snapshot:last_index_for(UId),
        {ok, ReadIndexes} = ra_snapshot:indexes(
                              SnapSubPath),
        ?assertEqual(ExpectedIndexes, ReadIndexes)
    after
        meck:unload(MockMod)
    end,
    ok.

init_recover_missing_indexes(Config) ->
    UId = ?config(uid, Config),
    Live = [15, 10, 5],
    with_live_indexes_machine(
      fun (Machine) ->
              State0 = init_state(Config, Machine),
              SnapPath = write_snapshot(55, 2, {state, Live}, snapshot,
                                        State0, Machine),
              ok = file:delete(filename:join(SnapPath, <<"indexes">>)),
              State = init_state(Config, Machine),
              {55, 2} = ra_snapshot:current(State),
              ?assertEqual(Live, ra_log_snapshot_state:live_indexes(
                                   ra_log_snapshot_state, UId)),
              ?assertEqual({ok, Live}, ra_snapshot:indexes(SnapPath))
      end).

init_recover_missing_indexes_no_live_indexes_callback(Config) ->
    UId = ?config(uid, Config),
    MockMod = ra_no_live_idx_test_machine,
    meck:new(MockMod, [non_strict]),
    meck:expect(MockMod, version, fun () -> 1 end),
    meck:expect(MockMod, which_module, fun (_) -> MockMod end),
    Machine = {machine, MockMod, #{}},
    try
        State0 = init_state(Config, Machine),
        SnapPath = write_snapshot(55, 2, ?FUNCTION_NAME, snapshot, State0,
                                  Machine),
        ok = file:delete(filename:join(SnapPath, <<"indexes">>)),
        meck:new(ra_log_snapshot, [passthrough]),
        try
            State = init_state(Config, Machine),
            {55, 2} = ra_snapshot:current(State),
            %% validate/1 recovers internally, so only a rebuild would
            %% call recover/1 through the module
            ?assertEqual(0, meck:num_calls(ra_log_snapshot, recover, '_'))
        after
            meck:unload(ra_log_snapshot)
        end,
        ?assertEqual([], ra_log_snapshot_state:live_indexes(
                           ra_log_snapshot_state, UId)),
        ?assertEqual({ok, []}, ra_snapshot:indexes(SnapPath))
    after
        meck:unload(MockMod)
    end.

empty_live_indexes_are_written(Config) ->
    State0 = init_state(Config),
    SnapPath = write_snapshot(55, 2, ?FUNCTION_NAME, snapshot, State0,
                              {machine, ?MACMOD, #{}}),
    ?assertEqual({ok, []}, ra_snapshot:indexes(SnapPath)),
    ?assert(filelib:is_regular(filename:join(SnapPath, <<"indexes">>))).

live_indexes_written_when_prepare_changes_state(Config) ->
    Live = [15, 10, 5],
    meck:new(ra_log_snapshot, [passthrough]),
    meck:expect(ra_log_snapshot, prepare,
                fun (_Idx, MacState) -> {prepared, MacState} end),
    try
        with_live_indexes_machine(
          fun (Machine) ->
                  State0 = init_state(Config, Machine),
                  SnapPath = write_snapshot(55, 2, {state, Live}, snapshot,
                                            State0, Machine),
                  ?assertEqual({ok, Live}, ra_snapshot:indexes(SnapPath))
          end)
    after
        meck:unload(ra_log_snapshot)
    end.

promote_checkpoint_missing_indexes(Config) ->
    promote_checkpoint_bad_indexes(
      Config, fun (File) -> ok = file:delete(File) end).

promote_checkpoint_corrupt_indexes(Config) ->
    promote_checkpoint_bad_indexes(
      Config, fun (File) -> ok = file:write_file(File, <<>>) end).

promote_checkpoint_bad_indexes(Config, BreakFun) ->
    UId = ?config(uid, Config),
    Live = [15, 10, 5],
    with_live_indexes_machine(
      fun (Machine) ->
              State0 = init_state(Config, Machine),
              CPPath = write_snapshot(55, 2, {state, Live}, checkpoint,
                                      State0, Machine),
              BreakFun(filename:join(CPPath, <<"indexes">>)),
              %% re-init to pick up the checkpoint from disk
              State1 = init_state(Config, Machine),
              {55, 2} = ra_snapshot:latest_checkpoint(State1),
              {true, State2, [{bg_work, Fun, _}]} =
                  ra_snapshot:promote_checkpoint(55, State1),
              Fun(),
              receive
                  {ra_log_event,
                   {snapshot_written, {55, 2} = IdxTerm, Indexes,
                    snapshot, Size, _}} ->
                      ?assertEqual(Live, Indexes),
                      _ = ra_snapshot:complete_snapshot(IdxTerm, snapshot,
                                                        Indexes, Size, State2),
                      ?assertEqual(Live, ra_log_snapshot_state:live_indexes(
                                           ra_log_snapshot_state, UId))
              after 1000 ->
                        error(snapshot_event_timeout)
              end
      end).

with_live_indexes_machine(Fun) ->
    MockMod = ra_live_idx_test_machine,
    meck:new(MockMod, [non_strict]),
    meck:expect(MockMod, version, fun () -> 1 end),
    meck:expect(MockMod, which_module, fun (_) -> MockMod end),
    meck:expect(MockMod, live_indexes, fun ({state, Idxs}) -> Idxs end),
    try
        Fun({machine, MockMod, #{}})
    after
        meck:unload(MockMod)
    end.

write_snapshot(Idx, Term, MacState, Kind, State0, {machine, MacMod, _}) ->
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(meta(Idx, Term, [node()]), MacMod,
                                   MacState, Kind, State0),
    Fun(),
    receive
        {ra_log_event,
         {snapshot_written, {Idx, Term} = IdxTerm, Indexes, Kind, Size, _}} ->
            _ = ra_snapshot:complete_snapshot(IdxTerm, Kind, Indexes, Size,
                                              State1)
    after 1000 ->
              error(snapshot_event_timeout)
    end,
    ra_snapshot:make_snapshot_dir(ra_snapshot:directory(State1, Kind),
                                  Idx, Term).

%% Test writing and recovering from a recovery checkpoint
recovery_checkpoint_write_and_recover(Config) ->
    State0 = init_state(Config),
    Meta = meta(100, 3, [node()]),
    MacState = ?FUNCTION_NAME,

    %% Write a recovery checkpoint
    {ok, State1} = ra_snapshot:write_recovery_checkpoint(
                     Meta, MacState, ra_log_snapshot, State0),

    %% Verify recovery checkpoint is set
    {100, 3} = ra_snapshot:recovery_checkpoint(State1),
    100 = ra_snapshot:highest_idx(State1),

    %% Recover from the recovery checkpoint using dedicated function
    {ok, RecoveredMeta, RecoveredState} =
        ra_snapshot:recover_recovery_checkpoint(State1),
    ?assertEqual(Meta, RecoveredMeta),
    ?assertEqual(MacState, RecoveredState),

    %% ra_snapshot:recover/1 should return no_current_snapshot since
    %% there's no regular snapshot or checkpoint
    {error, no_current_snapshot} = ra_snapshot:recover(State1),
    ok.

%% Test that recovery checkpoint is deleted when a snapshot overtakes it
recovery_checkpoint_deleted_when_snapshot_overtakes(Config) ->
    State0 = init_state(Config),
    RecoveryDir = ?config(recovery_checkpoint_dir, Config),

    %% First write a recovery checkpoint at index 50
    RCMeta = meta(50, 2, [node()]),
    {ok, State1} = ra_snapshot:write_recovery_checkpoint(
                     RCMeta, rc_state, ra_log_snapshot, State0),
    {50, 2} = ra_snapshot:recovery_checkpoint(State1),

    %% Verify the recovery checkpoint directory exists
    RCSnapDir = ra_snapshot:make_snapshot_dir(RecoveryDir, 50, 2),
    true = filelib:is_dir(RCSnapDir),

    %% Now write a snapshot at index 100 (higher than recovery checkpoint)
    SnapMeta = meta(100, 3, [node()]),
    {State2, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(SnapMeta, ?MACMOD, snap_state, snapshot, State1),
    Fun(),
    receive
        {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
            State3 = ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State2),
            %% Recovery checkpoint should be deleted
            undefined = ra_snapshot:recovery_checkpoint(State3),
            %% Directory should be gone
            false = filelib:is_dir(RCSnapDir),
            ok
    after 1000 ->
              error(snapshot_event_timeout)
    end,
    ok.

%% Test that corrupt recovery checkpoint falls back to snapshot
recovery_checkpoint_corrupt_fallback(Config) ->
    State0 = init_state(Config),
    RecoveryDir = ?config(recovery_checkpoint_dir, Config),

    %% First write a snapshot at index 50
    SnapMeta = meta(50, 2, [node()]),
    {State1, [{bg_work, Fun, _}]} =
        ra_snapshot:begin_snapshot(SnapMeta, ?MACMOD, snap_state, snapshot, State0),
    Fun(),
    State2 = receive
                 {ra_log_event, {snapshot_written, IdxTerm, Indexes, snapshot, SnapshotSize, _}} ->
                     ra_snapshot:complete_snapshot(IdxTerm, snapshot, Indexes, SnapshotSize, State1)
             after 1000 ->
                       error(snapshot_event_timeout)
             end,
    {50, 2} = ra_snapshot:current(State2),

    %% Write a recovery checkpoint at index 100 (higher)
    RCMeta = meta(100, 3, [node()]),
    {ok, State3} = ra_snapshot:write_recovery_checkpoint(
                     RCMeta, rc_state, ra_log_snapshot, State2),
    {100, 3} = ra_snapshot:recovery_checkpoint(State3),

    %% Corrupt the recovery checkpoint by deleting the snapshot.dat file
    RCSnapDir = ra_snapshot:make_snapshot_dir(RecoveryDir, 100, 3),
    ok = file:delete(filename:join(RCSnapDir, "snapshot.dat")),

    %% Re-initialize to simulate restart - corrupt RC should be detected
    %% and deleted, falling back to the snapshot
    ets:delete_all_objects(ra_log_snapshot_state),
    Recover = init_state(Config),

    %% Recovery checkpoint should be undefined (deleted due to corruption)
    undefined = ra_snapshot:recovery_checkpoint(Recover),
    %% Snapshot should still be current
    {50, 2} = ra_snapshot:current(Recover),

    %% Recover should use the snapshot (now returns 3-tuple without Kind)
    {ok, RecoveredMeta, snap_state} = ra_snapshot:recover(Recover),
    ?assertEqual(SnapMeta, RecoveredMeta),
    ok.

%% Regression test for https://github.com/rabbitmq/ra/pull/602
%% When a checkpoint write completes after promote_checkpoint has
%% overwritten `pending` with a snapshot entry, the checkpoint
%% completion must not clear `pending` — otherwise the subsequent
%% snapshot completion is silently discarded.
checkpoint_complete_does_not_clobber_pending_snapshot(Config) ->
    UId = ?config(uid, Config),
    State0 = init_state(Config),

    %% 1. Write and complete a checkpoint at index 55 so it is promotable.
    CPMeta = meta(55, 2, [node()]),
    {State1, [{bg_work, CPFun1, _}]} =
        ra_snapshot:begin_snapshot(CPMeta, ?MACMOD, ?FUNCTION_NAME,
                                   checkpoint, State0),
    CPFun1(),
    State2 =
        receive
            {ra_log_event,
             {snapshot_written, {55, 2} = CPIdxTerm1,
              CPIndexes1, checkpoint, CPSize1, _}} ->
                ra_snapshot:complete_snapshot(CPIdxTerm1, checkpoint,
                                             CPIndexes1, CPSize1, State1)
        after 1000 -> error(snapshot_event_timeout)
        end,
    undefined = ra_snapshot:pending(State2),
    {55, 2} = ra_snapshot:latest_checkpoint(State2),

    %% 2. Begin a second checkpoint at index 100 (still in flight).
    CP2Meta = meta(100, 2, [node()]),
    {State3, [{bg_work, CPFun2, _}]} =
        ra_snapshot:begin_snapshot(CP2Meta, ?MACMOD, ?FUNCTION_NAME,
                                   checkpoint, State2),
    {{100, 2}, checkpoint} = ra_snapshot:pending(State3),
    CPFun2(),

    %% 3. Before completing checkpoint 100, promote checkpoint 55 to a
    %%    snapshot.  This overwrites pending with {{55,2}, snapshot}.
    {true, State4, [{bg_work, PromoteFun, _}]} =
        ra_snapshot:promote_checkpoint(100, State3),
    {{55, 2}, snapshot} = ra_snapshot:pending(State4),
    PromoteFun(),

    %% 4. Now complete the checkpoint-100 write.  The fix ensures that
    %%    pending (which now points at the promoted snapshot) is NOT cleared.
    State5 =
        receive
            {ra_log_event,
             {snapshot_written, {100, 2} = CPIdxTerm2,
              CPIndexes2, checkpoint, CPSize2, _}} ->
                ra_snapshot:complete_snapshot(CPIdxTerm2, checkpoint,
                                             CPIndexes2, CPSize2, State4)
        after 1000 -> error(snapshot_event_timeout)
        end,
    {{55, 2}, snapshot} = ra_snapshot:pending(State5),

    %% 5. Complete the promoted snapshot.  This must succeed: current is
    %%    updated and pending is cleared.
    State6 =
        receive
            {ra_log_event,
             {snapshot_written, {55, 2} = SnapIdxTerm,
              SnapIndexes, snapshot, SnapSize, _}} ->
                ra_snapshot:complete_snapshot(SnapIdxTerm, snapshot,
                                             SnapIndexes, SnapSize, State5)
        after 1000 -> error(snapshot_event_timeout)
        end,
    undefined = ra_snapshot:pending(State6),
    {55, 2} = ra_snapshot:current(State6),
    55 = ra_snapshot:last_index_for(UId),
    ok.

init_state(Config) ->
    init_state(Config, undefined).

init_state(Config, Machine) ->
    ra_snapshot:init(?config(uid, Config), ra_log_snapshot,
                     ?config(snap_dir, Config),
                     ?config(checkpoint_dir, Config),
                     ?config(recovery_checkpoint_dir, Config),
                     Machine, undefined,
                     ?config(max_checkpoints, Config)).

meta(Idx, Term, Cluster) ->
    #{index => Idx,
      term => Term,
      cluster => Cluster,
      machine_version => 1}.

%% ra_machine fakes
version() -> 1.
live_indexes(_) -> [].
