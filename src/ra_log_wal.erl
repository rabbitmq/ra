%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%% Copyright (c) 2017-2025 Broadcom. All Rights Reserved. The term Broadcom refers to Broadcom Inc. and/or its subsidiaries.
%%
%% @hidden
-module(ra_log_wal).
-behaviour(gen_batch_server).

-export([start_link/1,
         init/1,
         handle_batch/2,
         terminate/2,
         format_status/1
        ]).

-export([
         write/6,
         write/7,
         write_batch/2,
         last_writer_seq/2,
         force_roll_over/1,
         forget_writer/2,
         fill_ratio/1]).

-export([wal2list/1]).

-compile([inline_list_funcs]).
-compile(inline).

-include("ra.hrl").

-define(CURRENT_VERSION, 1).
-define(MAGIC, "RAWA").
-define(HEADER_SIZE, 5).

-define(C_WAL_FILES, 1).
-define(C_BATCHES, 2).
-define(C_WRITES, 3).
-define(C_BYTES_WRITTEN, 4).
-define(C_CURRENT_FILE_SIZE, 5).
-define(C_MAX_FILE_SIZE, 6).
-define(COUNTER_FIELDS,
        [{wal_files, ?C_WAL_FILES, counter, "Number of write-ahead log files created"},
         {batches, ?C_BATCHES, counter, "Number of batches written"},
         {writes, ?C_WRITES, counter, "Number of entries written"},
         {bytes_written, ?C_BYTES_WRITTEN, counter, "Number of bytes written"},
         {current_file_size, ?C_CURRENT_FILE_SIZE, gauge,
          "Current WAL file size in bytes"},
         {max_file_size, ?C_MAX_FILE_SIZE, gauge,
          "Maximum WAL file size in bytes"}
         ]).

-define(FILE_MODES, [raw, write, read, binary]).

% a writer_id consists of a unique local name (see ra_directory) and a writer's
% current pid().
% The pid is used for the immediate writer notification
% The atom is used by the segment writer to send the segments
% This has the effect that a restarted server has a different identity in terms
% of it's write notification but the same identity in terms of it's ets
% tables and segment notification
-type writer_id() :: {ra_uid(), pid()}.

-record(batch_writer, {smallest_live_idx :: ra_index(),
                       tid :: ets:tid(),
                       uid :: term(),
                       seq :: ra_seq:state(),
                       term :: ra_term(),
                       old :: undefined | #batch_writer{}
                      }).

-record(batch, {num_writes = 0 :: non_neg_integer(),
                waiting = #{} :: #{pid() => #batch_writer{}},
                pending = [] :: iolist(),
                %% bytes written in this batch, so that ?C_BYTES_WRITTEN can
                %% be updated once per batch rather than per entry
                bytes = 0 :: non_neg_integer(),
                %% the smallest live index per writer, resolved once per
                %% batch rather than looked up per entry
                smallest = #{} :: #{ra_uid() => ra:index()}
               }).

-type writer_name_cache() :: {NextIntId :: non_neg_integer(),
                              #{writer_id() => binary()}}.

-record(conf, {dir :: file:filename_all(),
               system :: atom(),
               segment_writer = ra_log_segment_writer :: atom() | pid(),
               compute_checksums = false :: boolean(),
               max_size_bytes :: non_neg_integer(),
               max_entries :: undefined | non_neg_integer(),
               recovery_chunk_size = ?WAL_RECOVERY_CHUNK_SIZE :: non_neg_integer(),
               sync_method = datasync :: sync | datasync | none,
               counter :: counters:counters_ref(),
               mem_tables_tid :: ets:tid(),
               names :: ra_system:names(),
               explicit_gc = false :: boolean(),
               pre_allocate = false :: boolean(),
               ra_log_snapshot_state_tid :: ets:tid()
              }).

-record(wal, {fd :: option(file:io_device()),
              filename :: option(file:filename()),
              file_size = 0 :: non_neg_integer(),
              writer_name_cache = {0, #{}} :: writer_name_cache(),
              max_size :: non_neg_integer(),
              entry_count = 0 :: non_neg_integer(),
              ranges = #{} :: #{ra_uid() =>
                                [{ets:tid(), {ra:index(), ra:index()}}]}
              }).

-record(recovery, {mode :: initial | post_boot,
                   ranges = #{} :: #{ra_uid() =>
                                     [{ets:tid(), ra_seq:state()}]},
                   tables = #{} :: #{ra_uid() => ra_mt:state()},
                   writers = #{} :: #{ra_uid() => {in_seq, ra:index()}},
                   %% post_boot: the indexes of each mem table that an
                   %% earlier file of this recovery already asked the
                   %% segment writer to flush
                   handed = #{} :: #{{ra_uid(), ets:tid()} =>
                                     [ra_seq:state()]}
                  }).
-record(state, {conf = #conf{},
                file_num = 0 :: non_neg_integer(),
                wal :: #wal{} | undefined,
                % writers that have attempted to write an non-truncating
                % out of seq % entry.
                % No further writes are allowed until the missing
                % index has been received.
                % out_of_seq are kept after a roll over or until
                % a truncating write is received.
                % no attempt is made to recover this information after a crash
                % beyond the available WAL files
                % all writers seen within the lifetime of a WAL file
                % and the last index seen
                writers = #{} :: #{ra_uid() =>
                                   {in_seq | out_of_seq, ra_index()}},
                batch :: option(#batch{})
               }).

-type state() :: #state{}.
-type wal_conf() :: #{names := ra_system:names(),
                      system := atom(),
                      dir := file:filename_all(),
                      max_size_bytes => non_neg_integer(),
                      max_entries => non_neg_integer(),
                      compute_checksums => boolean(),
                      pre_allocate => boolean(),
                      sync_method => sync | datasync,
                      recovery_chunk_size  => non_neg_integer(),
                      hibernate_after => infinity | non_neg_integer(),
                      max_batch_size => non_neg_integer(),
                      garbage_collect => boolean(),
                      min_heap_size => non_neg_integer(),
                      min_bin_vheap_size => non_neg_integer()
                     }.

-export_type([wal_conf/0]).

-type wal_command() ::
    {append, writer_id(), ets:tid(), PrevIndex :: ra:index() | -1,
     Index :: ra:index(), Term :: ra_term(), wal_cmd()}.

-type wal_op() :: {cast, wal_command()} |
                  {call, from(), wal_command()}.
-type wal_cmd() :: term() | {ttb, iodata()}.

-spec write(atom() | pid(), writer_id(), ets:tid(), ra_index(), ra_term(),
            wal_cmd()) ->
    {ok, pid()} | {error, wal_down}.
write(Wal, From, MtTid, Idx, Term, Cmd) ->
    %% normal operation where we assume a contiguous sequence
    %% this may be removed at some point
    write(Wal, From, MtTid, Idx-1, Idx, Term, Cmd).

-spec write(atom() | pid(), writer_id(), ets:tid(),
            PrevIndex :: ra:index() | -1,
            Index :: ra_index(),
            Term :: ra_term(),
            wal_cmd()) ->
    {ok, pid()} | {error, wal_down}.
write(Wal, {_, _} = From, MtTid, PrevIdx, Idx, Term, Cmd)
  when is_integer(Idx) andalso
       is_integer(PrevIdx) andalso
       is_integer(Term) andalso
       PrevIdx < Idx ->
    named_cast(Wal, {append, From, MtTid, PrevIdx, Idx, Term, Cmd}).

-spec write_batch(Wal :: atom() | pid(), [wal_command()]) ->
    {ok, pid()} | {error, wal_down}.
write_batch(Wal, WalCommands) when is_pid(Wal) ->
    case is_process_alive(Wal) of
        true ->
            gen_batch_server:cast_batch(Wal, WalCommands),
            {ok, Wal};
        false ->
            {error, wal_down}
    end;
write_batch(Wal, WalCommands) when is_atom(Wal) ->
    case whereis(Wal) of
        undefined ->
            {error, wal_down};
        Pid when is_pid(Pid) ->
            write_batch(Pid, WalCommands)
    end.

-spec last_writer_seq(Wal :: atom() | pid(), ra:uid()) ->
    {ok, undefined | ra:index()} | {error, wal_down}.
last_writer_seq(Wal, UId) when is_pid(Wal) ->
    case is_process_alive(Wal) of
        true ->
            {ok, gen_batch_server:call(Wal, {?FUNCTION_NAME, UId}, infinity)};
        false ->
            {error, wal_down}
    end;
last_writer_seq(Wal, UId) when is_atom(Wal) ->
    case whereis(Wal) of
        undefined ->
            {error, wal_down};
        Pid when is_pid(Pid) ->
            last_writer_seq(Pid, UId)
    end.

% force a wal file to roll over to a new file
% mostly useful for testing
force_roll_over(Wal) ->
    ok = gen_batch_server:cast(Wal, rollover),
    ok.

-spec forget_writer(atom() | pid(), ra_uid()) -> ok.
forget_writer(Wal, UId) ->
    gen_batch_server:cast(Wal, {forget_writer, UId}),
    ok.

-spec fill_ratio(atom()) -> float().
fill_ratio(WalName) ->
    case ra_counters:fetch(WalName) of
        undefined ->
            0.5;
        CRef ->
            Max = counters:get(CRef, ?C_MAX_FILE_SIZE),
            case Max > 0 of
                true ->
                    min(1.0, counters:get(CRef, ?C_CURRENT_FILE_SIZE) / Max);
                false ->
                    0.5
            end
    end.

%% ra_log_wal
%%
%% Writes Raft entries to shared persistent storage for multiple "writers"
%% fsyncs in batches, typically the write requests
%% received in the mailbox during
%% the previous fsync operation. Notifies all writers after each fsync batch.
%% Also have got a dynamically increasing max writes limit that grows in order
%% to trade-off latency for throughput.
%%
%% Entries are written to the .wal file as well as a per-writer mem table (ETS).
%% The mem table state is managed by ra_mt and tracked via the open_mem_tbls
%% ETS table (see ra_log_ets). Each writer maintains its own mem table chain
%% that allows entries to be read while older tables are being flushed to disk.
%%
%% Once the current .wal file is full a new one is opened. The
%% ra_log_segment_writer is notified of all the mem tables written to during
%% the lifetime of the .wal file and will begin writing these to on-disk segment
%% files. Once it has finished the current set of mem_tables it will delete the
%% corresponding .wal file.

-spec start_link(Config :: wal_conf()) ->
    {ok, pid()} |
    {error, {already_started, pid()}} |
    {error, wal_checksum_validation_failure}.
start_link(#{dir := _,
             system := _,
             names := #{wal := Name}} = Config)
  when is_atom(Name) ->
    WalMaxBatchSize = maps:get(max_batch_size, Config,
                               ?WAL_DEFAULT_MAX_BATCH_SIZE),
    Opts0 = case Config of
                #{hibernate_after := Hib}
                  when is_integer(Hib) ->
                    [{hibernate_after, Hib}];
                _ ->
                    []
            end,

    Options = [{reversed_batch, true},
               {flush_mailbox_on_terminate, {true, 10}},
               {max_batch_size, WalMaxBatchSize}
               | Opts0],

    % eqwalizer:ignore
    gen_batch_server:start_link({local, Name}, ?MODULE, Config, Options).

%%% Callbacks

-spec init(wal_conf()) ->
    {ok, state()} |
    {stop, wal_checksum_validation_failure} | {stop, term()}.
init(#{system := System,
       dir := Dir} = Conf0) ->
    #{max_size_bytes := MaxWalSize,
      max_entries := MaxEntries,
      recovery_chunk_size := RecoveryChunkSize,
      compute_checksums := ComputeChecksums,
      pre_allocate := PreAllocate,
      sync_method := SyncMethod,
      garbage_collect := Gc,
      min_heap_size := MinHeapSize,
      min_bin_vheap_size := MinBinVheapSize,
      names := #{wal := WalName,
                 segment_writer := SegWriter,
                 open_mem_tbls := MemTablesName} = Names} =
        merge_conf_defaults(Conf0),
    ?NOTICE("WAL in ~ts initialising with name ~ts", [System, WalName]),
    process_flag(trap_exit, true),
    % given ra_log_wal is effectively a fan-in sink it is likely that it will
    % at times receive large number of messages from a large number of
    % writers
    process_flag(message_queue_data, off_heap),
    process_flag(min_bin_vheap_size, MinBinVheapSize),
    process_flag(min_heap_size, MinHeapSize),
    CRef = ra_counters:new(WalName,
                           ?COUNTER_FIELDS,
                           #{ra_system => System, module => ?MODULE}),
    Conf = #conf{dir = Dir,
                 system = System,
                 segment_writer = SegWriter,
                 compute_checksums = ComputeChecksums,
                 max_size_bytes = max(?WAL_MIN_SIZE, MaxWalSize),
                 max_entries = MaxEntries,
                 recovery_chunk_size = RecoveryChunkSize,
                 sync_method = SyncMethod,
                 counter = CRef,
                 mem_tables_tid = ra_lib:unwrap(ets:whereis(MemTablesName)),
                 names = Names,
                 explicit_gc = Gc,
                 pre_allocate = PreAllocate,
                 ra_log_snapshot_state_tid = ra_lib:unwrap(
                                               ets:whereis(ra_log_snapshot_state))},
    try recover_wal(Dir, Conf) of
        Result ->
            % wait for the segment writer to process any flush requests
            % generated during recovery
            ok = ra_log_segment_writer:await(SegWriter),
            {ok, Result}
    catch _:Err:Stack ->
              ?ERROR("WAL in ~ts failed to initialise with ~p, stack ~p",
                     [System, Err, Stack]),
              {stop, Err}
    end.

-spec handle_batch([wal_op()], state()) ->
    {ok, [gen_batch_server:action()], state()}.
handle_batch(Ops, #state{conf = #conf{explicit_gc = Gc}} = State0) ->
    Actions0 = case Gc of
                   true ->
                       [garbage_collect];
                   false ->
                       []
               end,
    {State, Actions} = lists:foldr(fun handle_op/2,
                                   {start_batch(State0), Actions0}, Ops),
    %% process all ops
    {ok, Actions, complete_batch(State)}.

terminate(Reason, #state{conf = #conf{system = System}} = State) ->

    ?DEBUG("WAL in ~ts: terminating with ~0P", [System, Reason, 20]),
    _ = cleanup(State),
    ok.

format_status(#state{conf = #conf{sync_method = SyncMeth,
                                  compute_checksums = Cs,
                                  names = #{wal := WalName},
                                  max_size_bytes = MaxSize},
                     writers = Writers,
                     wal = #wal{file_size = FSize,
                                filename = Fn}}) ->
    #{sync_method => SyncMeth,
      compute_checksums => Cs,
      writers => maps:size(Writers),
      filename => filename:basename(Fn),
      current_size => FSize,
      max_size_bytes => MaxSize,
      counters => ra_counters:overview(WalName)
     }.

%% Internal

handle_op({cast, WalCmd}, {State, Actions}) ->
    {handle_msg(WalCmd, State), Actions};
handle_op({call, From, {last_writer_seq, UId}},
           {#state{writers = Writers} = State, Actions}) ->
    {_, Res} = maps:get(UId, Writers, {undefined, undefined}),
    {State, [{reply, From, Res} | Actions]};
handle_op({info, {'EXIT', _, Reason}}, _State) ->
    %% this is here for testing purposes only
    throw({stop, Reason}).

recover_wal(Dir, #conf{system = System,
                       segment_writer = SegWriter,
                       mem_tables_tid = MemTblsTid} = Conf) ->
    % ensure configured directory exists
    ok = ra_lib:make_dir(Dir),

    %% TODO: provide a proper ra_log_ets API to discover recovery mode
    Mode = case ets:info(MemTblsTid, size) of
               0 ->
                   %% there are no mem tables
                   initial;
               _ ->
                   %% in this case it is possible that the segment writer
                   %% could be flushing wal data right now so we need to
                   %% wait for the segment writer to finish the current work
                   %% before we get the wal files to recover
                   ok = ra_log_segment_writer:await(SegWriter),
                   post_boot
           end,
    {ok, Files0} = prim_file:list_dir(Dir),
    Files = [begin
                 ra_lib:zpad_upgrade(Dir, File, ".wal")
             end || File <- Files0,
                    filename:extension(File) == ".wal"],
    WalFiles = lists:sort(Files),
    SeedWriters = recover_writers(Dir),
    ?DEBUG("WAL in ~ts: recovered ~b writers from snapshot file",
           [System, map_size(SeedWriters)]),
    {FinalWriters, _FinalTables, _Handed} =
    lists:foldl(fun (F, {Writers0, Tables0, Handed0}) ->
                        ?DEBUG("WAL in ~ts: recovering ~ts, Mode ~s",
                               [System, F, Mode]),
                        WalFile = filename:join(Dir, F),
                        Fd = open_at_first_record(WalFile),
                        {Time, #recovery{ranges = Ranges,
                                         writers = Writers,
                                         tables = Tables}} =
                            timer:tc(fun () ->
                                             recover_wal_chunks(Conf, Fd,
                                                                Writers0,
                                                                Tables0,
                                                                Handed0, Mode)
                                     end),

                        ok = ra_log_segment_writer:accept_mem_tables(SegWriter,
                                                                     Ranges,
                                                                     WalFile),
                        close_existing(Fd),
                        ?DEBUG("WAL in ~ts: recovered ~ts time taken ~bms - recovered ~b writers",
                               [System, F, Time div 1000, map_size(Writers)]),
                        Handed = maps:fold(
                                   fun (UId, TidSeqs, Acc0) ->
                                           lists:foldl(
                                             fun ({Tid, Seq}, Acc) ->
                                                     K = {UId, Tid},
                                                     Acc#{K => [Seq | maps:get(K, Acc, [])]}
                                             end, Acc0, TidSeqs)
                                   end, Handed0, Ranges),
                        {Writers, Tables, Handed}
                end, {SeedWriters, #{}, #{}}, WalFiles),

    ?DEBUG("WAL in ~ts: final writers recovered ~b",
           [System, map_size(FinalWriters)]),

    %% trim writers for UIDs that are no longer registered
    RegisteredUIds = sets:from_list(
                       [UId || {_, UId}
                               <- ra_directory:list_registered(Conf#conf.names)],
                       [{version, 2}]),
    TrimmedWriters = maps:filter(
                       fun (UId, _) ->
                               sets:is_element(UId, RegisteredUIds)
                       end, FinalWriters),
    NumTrimmed = map_size(FinalWriters) - map_size(TrimmedWriters),
    NumTrimmed > 0 andalso
        ?DEBUG("WAL in ~ts: trimmed ~b stale writers",
               [System, NumTrimmed]),

    FileNum = extract_file_num(lists:reverse(WalFiles)),
    State = roll_over(#state{conf = Conf,
                             writers = TrimmedWriters,
                             file_num = FileNum}),
    % elp:ignore W0047 (no_garbage_collect)
    true = erlang:garbage_collect(),
    State.

extract_file_num([]) ->
    0;
extract_file_num([F | _]) ->
    ra_lib:zpad_extract_num(filename:basename(F)).


cleanup(#state{wal = #wal{fd = undefined}}) ->
    ok;
cleanup(#state{wal = #wal{fd = Fd}}) ->
    _ = ra_file:sync(Fd),
    ok.

serialize_header(UId, Trunc, {Next, Cache} = WriterCache) ->
    case Cache of
        #{UId := <<_:1, BinId:23/bitstring>>} when Trunc ->
            {<<1:1/unsigned, BinId/bitstring>>, 2, WriterCache};
        #{UId := BinId} ->
            {BinId, 3, WriterCache};
        _ ->
            % TODO: check overflows of Next
            % cache the header index binary to avoid re-creating it every time
            % sets Truncate  = false initially as this is the most common case
            T = case Trunc of true -> 1; false -> 0 end,
            BinId = <<0:1/unsigned, 1:1/unsigned, Next:22/unsigned>>,
            IdDataLen = byte_size(UId),
            Header = <<T:1/unsigned, 0:1/unsigned, Next:22/unsigned,
                       IdDataLen:16/unsigned, UId/binary>>,
            {Header, byte_size(Header),
             {Next + 1, Cache#{UId => BinId}}}
    end.

write_data({UId, Pid} = Id, MtTid, Idx, Term, Data0, Trunc, SmallestIndex,
           #state{conf = #conf{counter = Counter,
                               compute_checksums = ComputeChecksum} = _Cfg,
                  batch = Batch0,
                  writers = Writers,
                  wal = #wal{writer_name_cache = Cache0,
                             file_size = FileSize,
                             entry_count = Count} = Wal} = State0) ->
    % if the next write is going to exceed the configured max wal size
    % we roll over to a new wal.
    case should_roll_wal(State0) of
        true ->
            State = complete_batch_and_roll(State0),
            write_data(Id, MtTid, Idx, Term, Data0, Trunc, SmallestIndex, State);
        false ->
            EntryData = case Data0 of
                            {ttb, Bin} ->
                                Bin;
                            _ ->
                                to_binary(Data0)
                        end,
            EntryDataLen = iolist_size(EntryData),
            {HeaderData, HeaderLen, Cache} = serialize_header(UId, Trunc, Cache0),
            % fixed overhead =
            % 24 bytes 2 * 64bit ints (idx, term) + 2 * 32 bit ints (checksum, datalen)
            DataSize = HeaderLen + 24 + EntryDataLen,

            Entry = [<<Idx:64/unsigned,
                       Term:64/unsigned>> |
                     EntryData],
            Checksum = case ComputeChecksum of
                           true -> erlang:adler32(Entry);
                           false -> 0
                       end,
            Record = [HeaderData,
                      <<Checksum:32/integer, EntryDataLen:32/unsigned>> |
                      Entry],
            Batch1 = incr_batch(Batch0, UId, Pid, MtTid,
                                Idx, Term, Record, SmallestIndex),
            %% ?C_BYTES_WRITTEN is cumulative so it is accumulated here and
            %% added once per batch in complete_batch/1. ?C_CURRENT_FILE_SIZE
            %% is deliberately still updated per entry: fill_ratio/1 reads it
            %% and callers use that for back pressure, so it should not lag a
            %% batch behind.
            Batch = Batch1#batch{bytes = Batch1#batch.bytes + DataSize},
            NewFileSize = FileSize + DataSize,
            counters:put(Counter, ?C_CURRENT_FILE_SIZE, NewFileSize),
            State0#state{batch = Batch,
                         wal = Wal#wal{writer_name_cache = Cache,
                                       file_size = NewFileSize,
                                       entry_count = Count + 1},
                         writers = Writers#{UId => {in_seq, Idx}}}
    end.


handle_msg({append, {UId, Pid} = Id, MtTid, ExpectedPrevIdx, Idx, Term, Entry},
           #state{conf = Conf,
                  batch = Batch0,
                  writers = Writers} = State1) ->
    %% The smallest live index is resolved once per writer per batch rather
    %% than per entry. A snapshot completing mid batch is therefore noticed
    %% one batch later, which only means an entry that could have been
    %% dropped gets written. Recovery and the segment writer both re-read
    %% the snapshot state, so they still skip it.
    {SmallestIdx, State0} =
        case Batch0 of
            #batch{smallest = #{UId := S}} ->
                {S, State1};
            #batch{smallest = Sm} ->
                S = smallest_live_index(Conf, UId),
                {S, State1#state{batch =
                                     Batch0#batch{smallest = Sm#{UId => S}}}};
            _ ->
                {smallest_live_index(Conf, UId), State1}
        end,
    %% detect if truncating flag should be set
    Trunc = Idx == SmallestIdx,

    case maps:get(UId, Writers, undefined) of
        _ when Idx < SmallestIdx ->
            %% the smallest live index for the last snapshot is higher than
            %% this index, just drop it
            LastIdx = SmallestIdx - 1,
            State0#state{writers = Writers#{UId => {in_seq, LastIdx}}};
        {_, PrevIdx}
          when ExpectedPrevIdx =< PrevIdx orelse
               Trunc ->
            %% if the passed in previous index is less than the last written
            %% index (gap detection) _or_ it is a truncation
            %% then we can proceed and write the entry
            write_data(Id, MtTid, Idx, Term, Entry, Trunc, SmallestIdx, State0);
        undefined ->
            %% no state for the UId is known so go ahead and write
            write_data(Id, MtTid, Idx, Term, Entry, false, SmallestIdx, State0);
        {out_of_seq, _} ->
            % writer is out of seq simply ignore drop the write
            % TODO: capture metric for dropped writes?
            State0;
        {in_seq, PrevIdx} ->
            % writer was in seq but has sent an out of seq entry
            % notify writer
            ?DEBUG("WAL in ~ts: requesting resend for `~s`, "
                   "last idx ~b idx received (~b,~b)",
                   [Conf#conf.system, UId, PrevIdx, ExpectedPrevIdx, Idx]),
            Pid ! {ra_log_event, {resend_write, PrevIdx + 1}},
            State0#state{writers = Writers#{UId => {out_of_seq, PrevIdx}}}
    end;
handle_msg({query, Fun}, State) ->
    %% for testing
    ?CATCH(Fun(State)),
    State;
handle_msg(rollover, State) ->
    complete_batch_and_roll(State);
handle_msg({forget_writer, UId}, #state{writers = Writers} = State) ->
    State#state{writers = maps:remove(UId, Writers)}.

incr_batch(#batch{num_writes = Writes,
                  waiting = Waiting0,
                  pending = Pend} = Batch,
           UId, Pid, MT_TID = MtTid,
           Idx, TERM = Term, Data, SmallestLiveIdx) ->
    Waiting = case Waiting0 of
                  #{Pid := #batch_writer{term = TERM,
                                         tid = MT_TID,
                                         seq = Seq0} = W} ->
                      %% The Tid and term is the same so add to
                      %% current batch_writer
                      Seq = case Idx > ra_seq:last(Seq0) of
                                true ->
                                    ra_seq:append(Idx, Seq0);
                                false ->
                                    %% this is a rewrite / resend
                                    %% we need to limit the seq before
                                    %% appending
                                    ra_seq:append(Idx, ra_seq:limit(Idx - 1,
                                                                    Seq0))
                            end,
                      Waiting0#{Pid => W#batch_writer{seq = Seq,
                                                      smallest_live_idx = SmallestLiveIdx,
                                                      term = Term}};
                  _ ->
                      %% The tid or term is different
                      %% open a new batch writer for the new tid and term
                      PrevBatchWriter = maps:get(Pid, Waiting0, undefined),
                      Writer = #batch_writer{smallest_live_idx = SmallestLiveIdx,
                                             tid = MtTid,
                                             seq = ra_seq:append(Idx, []),
                                             uid = UId,
                                             term = Term,
                                             old = PrevBatchWriter},
                      Waiting0#{Pid => Writer}
              end,

    Batch#batch{num_writes = Writes + 1,
                waiting = Waiting,
                pending = [Pend | Data]}.

complete_batch_and_roll(#state{} = State0) ->
    State = complete_batch(State0),
    roll_over(start_batch(State)).

roll_over(#state{wal = Wal0, file_num = Num0,
                 writers = Writers,
                 conf = #conf{dir = Dir,
                              system = System,
                              segment_writer = SegWriter,
                              max_size_bytes = MaxBytes} = Conf0} = State0) ->
    counters:add(Conf0#conf.counter, ?C_WAL_FILES, 1),
    Num = Num0 + 1,
    Fn = ra_lib:zpad_filename("", "wal", Num),
    NextFile = filename:join(Dir, Fn),
    ?DEBUG("WAL in ~ts: opening new file ~ts", [System, Fn]),
    %% if this is the first wal since restart randomise the first
    %% max wal size to reduce the likelihood that each erlang node will
    %% flush mem tables at the same time
    NextMaxBytes =
        case Wal0 of
            undefined ->
                %% persist writers map so that sequence tracking survives
                %% crashes even after all WAL files have been deleted by
                %% the segment writer
                ok = persist_writers(Dir, Writers),
                Half = MaxBytes div 2,
                Half + rand:uniform(Half);
            #wal{ranges = Ranges,
                 filename = Filename} ->
                _ = file:advise(Wal0#wal.fd, 0, 0, dont_need),
                ok = close_file(Wal0#wal.fd),
                %% floor all sequences
                MemTables = maps:map(
                              fun (UId, TidRanges) ->
                                      SmallestIdx = smallest_live_index(Conf0, UId),
                                      [{Tid, ra_seq:floor(SmallestIdx, Seq)}
                                       || {Tid, Seq} <- TidRanges]
                              end, Ranges),
                %% persist writers map before handing the mem tables to the
                %% segment writer: accept_mem_tables is async and the segment
                %% writer deletes Filename once flushed, so the snapshot must
                %% be written first or a crash could lose both
                ok = persist_writers(Dir, Writers),
                ok = ra_log_segment_writer:accept_mem_tables(SegWriter,
                                                             MemTables,
                                                             Filename),
                MaxBytes
        end,

    {Conf, Wal} = open_wal(NextFile, NextMaxBytes, Conf0),
    counters:put(Conf#conf.counter, ?C_CURRENT_FILE_SIZE, 0),
    counters:put(Conf#conf.counter, ?C_MAX_FILE_SIZE, NextMaxBytes),
    %% ignore the result as not supported on windows
    _ = ra_lib:sync_dir(Dir),
    State0#state{conf = Conf,
                 wal = Wal,
                 file_num = Num}.

open_wal(File, Max, #conf{} = Conf0) ->
    {ok, Fd} = prepare_file(File, ?FILE_MODES),
    Conf = maybe_pre_allocate(Conf0, Fd, Max),
    {Conf, #wal{fd = Fd,
                max_size = Max,
                filename = File}}.

persist_writers(Dir, Writers) ->
    File = writers_snapshot_file(Dir),
    Tmp = File ++ ".tmp",
    Bin = term_to_binary(Writers),
    %% this is a recovery optimisation only: recover_writers/1 falls back to
    %% #{} if the file is missing, truncated or undecodable, so the fsync
    %% that Sync = true would cost here isn't needed
    ok = ra_lib:write_file(Tmp, Bin, false),
    ok = prim_file:rename(Tmp, File).

recover_writers(Dir) ->
    File = writers_snapshot_file(Dir),
    case file:read_file(File) of
        {ok, Bin} ->
            try binary_to_term(Bin)
            catch _:Err ->
                ?WARN("~ts: failed to deserialise writers snapshot ~ts: ~p",
                      [Dir, File, Err]),
                #{}
            end;
        {error, enoent} ->
            #{};
        {error, Reason} ->
            ?WARN("~ts: failed to read writers snapshot ~ts: ~p",
                  [Dir, File, Reason]),
            #{}
    end.

writers_snapshot_file(Dir) ->
    filename:join(Dir, "writers.snapshot").

prepare_file(File, Modes) ->
    Tmp = make_tmp(File),
    %% rename is atomic-ish so we will never accidentally write an empty wal file
    %% using prim_file here as file:rename/2 uses the file server
    ok = prim_file:rename(Tmp, File),
    case file:open(File, Modes) of
        {ok, Fd2} ->
            {ok, ?HEADER_SIZE} = file:position(Fd2, ?HEADER_SIZE),
            {ok, Fd2};
        {error, _} = Err ->
            Err
    end.

make_tmp(File) when is_list(File) ->
    % eqwalizer:ignore
    Tmp = filename:rootname(File) ++ ".tmp",
    ok = ra_lib:write_file(Tmp, <<?MAGIC, ?CURRENT_VERSION:8/unsigned>>),
    Tmp.

maybe_pre_allocate(#conf{system = System,
                         pre_allocate = true} = Conf, Fd, Max0) ->
    Max = Max0 - ?HEADER_SIZE,
    case file:allocate(Fd, ?HEADER_SIZE, Max) of
        ok ->
            {ok, Max} = file:position(Fd, Max),
            ok = file:truncate(Fd),
            {ok, ?HEADER_SIZE} = file:position(Fd, ?HEADER_SIZE),
            Conf;
        {error, _} ->
            %% fallocate may not be supported, fall back to fsync instead
            %% of fdatasync
            ?INFO("WAL in ~ts: preallocation may not be supported by the file system"
                  " falling back to fsync instead of fdatasync",
                  [System]),
            Conf#conf{pre_allocate = false}
    end;
maybe_pre_allocate(Conf, _Fd, _Max0) ->
    Conf.

close_file(undefined) ->
    ok;
close_file(Fd) ->
    file:close(Fd).

start_batch(#state{conf = #conf{counter = CRef}} = State) ->
    ok = counters:add(CRef, ?C_BATCHES, 1),
    State#state{batch = #batch{}}.

flush_pending(#state{wal = #wal{fd = Fd},
                     batch = #batch{pending = Pend},
                     conf = #conf{sync_method = SyncMeth}} = State0) ->
    ok = file:write(Fd, Pend),
    sync(Fd, SyncMeth),
    State0#state{batch = undefined}.

sync(_Fd, none) ->
    ok;
sync(Fd, Meth) ->
    ok = file:Meth(Fd),
    ok.

complete_batch(#state{batch = undefined} = State) ->
    State;
complete_batch(#state{batch = #batch{waiting = Waiting,
                                     bytes = Bytes,
                                     num_writes = NumWrites},
                      wal = Wal,
                      conf = Cfg} = State0) ->
    % TS = erlang:system_time(microsecond),
    State = flush_pending(State0),
    % SyncTS = erlang:system_time(microsecond),
    Counter = Cfg#conf.counter,
    counters:add(Counter, ?C_WRITES, NumWrites),
    counters:add(Counter, ?C_BYTES_WRITTEN, Bytes),

    %% process writers
    Ranges = maps:fold(fun complete_batch_writer/3, Wal#wal.ranges, Waiting),
    State#state{wal = Wal#wal{ranges = Ranges}}.

complete_batch_writer(Pid, #batch_writer{smallest_live_idx = SmallestIdx,
                                         tid = MtTid,
                                         uid = UId,
                                         seq = Seq0,
                                         term = Term,
                                         old = undefined}, Ranges) ->
    Seq = ra_seq:floor(SmallestIdx, Seq0),
    Pid ! {ra_log_event, {written, Term, Seq}},
    update_ranges(Ranges, UId, MtTid, SmallestIdx, Seq);
complete_batch_writer(Pid, #batch_writer{old = #batch_writer{} = OldBw} = Bw,
                      Ranges0) ->
    Ranges = complete_batch_writer(Pid, OldBw, Ranges0),
    complete_batch_writer(Pid, Bw#batch_writer{old = undefined}, Ranges).

wal2list(File) ->
    Data = open_existing(File),
    dump_records(Data, []).

open_existing(File) ->
    case file:read_file(File) of
        {ok, <<?MAGIC, ?CURRENT_VERSION:8/unsigned, Data/binary>>} ->
            %% the only version currently supported
            Data;
        {ok, <<Magic:4/binary, UnknownVersion:8/unsigned, _/binary>>} ->
            exit({unknown_wal_file_format, Magic, UnknownVersion})
    end.

open_at_first_record(File) ->
    {ok, Fd} = file:open(File, [read, binary, raw]),
    case file:read(Fd, 5) of
        {ok, <<?MAGIC, ?CURRENT_VERSION:8/unsigned>>} ->
            %% the only version currently supported
            Fd;
        {ok, <<Magic:4/binary, UnknownVersion:8/unsigned>>} ->
            exit({unknown_wal_file_format, Magic, UnknownVersion})
    end.

close_existing(Fd) ->
    case file:close(Fd) of
        ok ->
            ok;
        {error, Reason} ->
            exit({could_not_close, Reason})
    end.

dump_records(<<_:1/unsigned, 0:1/unsigned, _:22/unsigned,
               IdDataLen:16/unsigned, _:IdDataLen/binary,
               _:32/integer,
               0:32/unsigned,
               _Idx:64/unsigned, _Term:64/unsigned,
               _EntryData:0/binary,
               _Rest/binary>>, Entries) ->
    Entries;
dump_records(<<_:1/unsigned, 0:1/unsigned, _Id2:22/unsigned,
               IdDataLen:16/unsigned, _Id:IdDataLen/binary,
               Crc:32/integer,
               EntryDataLen:32/unsigned,
               Idx:64/unsigned, Term:64/unsigned,
               EntryData:EntryDataLen/binary,
               Rest/binary>>, Entries) ->
    % TODO: recover writers info, i.e. last index seen
    case erlang:adler32(<<Idx:64/unsigned, Term:64/unsigned, EntryData/binary>>) of
        Crc ->
            dump_records(Rest, [{Idx, Term, binary_to_term(EntryData)} | Entries]);
        _ ->
            exit({crc_failed_for, Idx, EntryData})
    end;
dump_records(<<_:1/unsigned, 1:1/unsigned, _Id:22/unsigned,
               Crc:32/integer,
               EntryDataLen:32/unsigned,
               Idx:64/unsigned, Term:64/unsigned,
               EntryData:EntryDataLen/binary,
               Rest/binary>>, Entries) ->
    case erlang:adler32(<<Idx:64/unsigned, Term:64/unsigned, EntryData/binary>>) of
        Crc ->
            dump_records(Rest, [{Idx, Term, binary_to_term(EntryData)} | Entries]);
        _ ->
            exit({crc_failed_for, Idx, EntryData})
    end;
dump_records(<<>>, Entries) ->
    Entries.

recover_wal_chunks(#conf{} = Conf, Fd, Writers, Tables, Handed, Mode) ->
    Chunk = read_wal_chunk(Fd, Conf#conf.recovery_chunk_size),
    recover_records(Conf, Fd, Chunk, #{}, #recovery{mode = Mode,
                                                    writers = Writers,
                                                    tables = Tables,
                                                    handed = Handed}).
% All zeros indicates end of a pre-allocated wal file
recover_records(_, _Fd, <<0:1/unsigned, 0:1/unsigned, 0:22/unsigned,
                          IdDataLen:16/unsigned, _:IdDataLen/binary,
                          0:32/integer, 0:32/unsigned, _/binary>>,
                _Cache, State) ->
    State;
% First encounter of UId in this file
recover_records(#conf{names = Names} = Conf, Fd,
                <<Trunc:1/unsigned, 0:1/unsigned, IdRef:22/unsigned,
                  IdDataLen:16/unsigned, UId:IdDataLen/binary,
                  Checksum:32/integer,
                  EntryDataLen:32/unsigned,
                  Idx:64/unsigned, Term:64/unsigned,
                  EntryData:EntryDataLen/binary,
                  Rest/binary>> = Chunk,
                Cache0, State0) ->
    case ra_directory:is_registered_uid(Names, UId) of
        true ->
            Cache = Cache0#{IdRef => {UId, <<1:1/unsigned, IdRef:22/unsigned>>}},
            SmallestIdx = recover_smallest_idx(Conf, UId, Trunc == 1, Idx),
            case validate_checksum(Checksum, Idx, Term, EntryData) of
                ok when Idx >= SmallestIdx ->
                    State1 = handle_trunc(Conf, Trunc == 1, UId, Idx, State0),
                    case recover_entry(Names, UId,
                                       {Idx, Term, binary_to_term(EntryData)},
                                       SmallestIdx, State1) of
                        {ok, State} ->
                            recover_records(Conf, Fd, Rest, Cache, State);
                        {retry, State} ->
                            recover_records(Conf, Fd, Chunk, Cache, State)
                    end;
                ok ->
                    Writers = State0#recovery.writers,
                    recover_records(Conf, Fd, Rest, Cache,
                                    State0#recovery{writers =
                                                        maps:remove(UId, Writers)});
                error ->
                    System = Conf#conf.system,
                    ?DEBUG("WAL in ~ts: record failed CRC check. If this is the last record"
                           " recovery can resume", [System]),
                    %% if this is the last entry in the wal we can just drop the
                    %% record;
                    ok = is_last_record(Fd, Rest, Conf),
                    State0
            end;
        false ->
            recover_records(Conf, Fd, Rest, Cache0, State0)
    end;
recover_records(#conf{names = Names} = Conf, Fd,
                <<Trunc:1/unsigned, 1:1/unsigned, IdRef:22/unsigned,
                  Checksum:32/integer,
                  EntryDataLen:32/unsigned,
                  Idx:64/unsigned, Term:64/unsigned,
                  EntryData:EntryDataLen/binary,
                  Rest/binary>> = Chunk,
                Cache, State0) ->
    case Cache of
        #{IdRef := {UId, _}} ->
            SmallestIdx = recover_smallest_idx(Conf, UId, Trunc == 1, Idx),
            case validate_checksum(Checksum, Idx, Term, EntryData) of
                ok when Idx >= SmallestIdx ->
                    State1 = handle_trunc(Conf, Trunc == 1, UId, Idx, State0),
                    case recover_entry(Names, UId,
                                       {Idx, Term, binary_to_term(EntryData)},
                                       SmallestIdx, State1) of
                        {ok, State} ->
                            recover_records(Conf, Fd, Rest, Cache, State);
                        {retry, State} ->
                            recover_records(Conf, Fd, Chunk, Cache, State)
                    end;
                ok ->
                    recover_records(Conf, Fd, Rest, Cache, State0);
                error ->
                    System = Conf#conf.system,
                    ?DEBUG("WAL in ~ts: record failed CRC check. If this is the last record"
                           " recovery can resume", [System]),
                    %% if this is the last entry in the wal we can just drop the
                    %% record;
                    ok = is_last_record(Fd, Rest, Conf),
                    State0
            end;
        _ ->
            %% if the IdRef is not in the cache this refers to a deleted
            %% UId and we can just move on
            recover_records(Conf, Fd, Rest, Cache, State0)
    end;
recover_records(Conf, Fd, Chunk, Cache, State) ->
    % Not enough remainder to parse a whole record, need to read
    NextChunk = read_wal_chunk(Fd, Conf#conf.recovery_chunk_size),
    case NextChunk of
        <<>> ->
            %% we have reached the end of the file
            State;
        _ ->
            %% append this chunk to the remainder of the last chunk
            Chunk0 = <<Chunk/binary, NextChunk/binary>>,
            recover_records(Conf, Fd, Chunk0, Cache, State)
    end.

recover_smallest_idx(Conf, UId, Trunc, CurIdx) ->
    case Trunc of
        true ->
            max(CurIdx, smallest_live_index(Conf, UId));
        false ->
            smallest_live_index(Conf, UId)
    end.

is_last_record(_Fd, <<0:104, _/binary>>, _) ->
    ok;
is_last_record(Fd, Rest, Conf) ->
    case byte_size(Rest) < 13 of
        true ->
            case read_wal_chunk(Fd, 256) of
                <<>> ->
                    ok;
                Next ->
                    is_last_record(Fd, <<Rest/binary, Next/binary>>, Conf)
            end;
        false ->
            ?ERROR("WAL in ~ts: record failed CRC check during recovery. "
                   "Unable to recover WAL data safely", [Conf#conf.system]),
            throw(wal_checksum_validation_failure)

    end.

read_wal_chunk(Fd, Len) ->
    case file:read(Fd, Len) of
        {ok, <<Data/binary>>} ->
            Data;
        eof ->
            <<>>;
        {error, Reason} ->
            exit({could_not_read_wal_chunk, Reason})
    end.

validate_checksum(0, _, _, _) ->
    % checksum not used
    ok;
validate_checksum(Checksum, Idx, Term, Data) ->
    % building a binary just for the checksum may feel a bit wasteful
    % but this is only called during recovery which should be a rare event
    case erlang:adler32(<<Idx:64/unsigned, Term:64/unsigned, Data/binary>>) of
        Checksum ->
            ok;
        _ ->
            error
    end.

merge_conf_defaults(Conf) ->
    maps:merge(#{segment_writer => ra_log_segment_writer,
                 max_size_bytes => ?WAL_DEFAULT_MAX_SIZE_BYTES,
                 max_entries => undefined,
                 recovery_chunk_size => ?WAL_RECOVERY_CHUNK_SIZE,
                 compute_checksums => true,
                 pre_allocate => false,
                 garbage_collect => false,
                 sync_method => datasync,
                 min_bin_vheap_size => ?MIN_BIN_VHEAP_SIZE,
                 min_heap_size => ?MIN_HEAP_SIZE}, Conf).

to_binary(Term) ->
    term_to_iovec(Term).

should_roll_wal(#state{conf = #conf{max_entries = MaxEntries},
                       wal = #wal{max_size = MaxWalSize,
                                  file_size = FileSize,
                                  entry_count = Count}}) ->
    %% Initially, MaxWalSize was a hard limit for the file size: if FileSize +
    %% DataSize went over that limit, we would use a new file. This was an
    %% issue when DataSize was larger than the limit alone.
    %%
    %% The chosen solution is to only consider the current file size in the
    %% calculation. It means that after DataSize bytes are written, the file
    %% will be larger than the configured maximum size. But at least it will
    %% accept Ra commands larger than the max WAL size.
    FileSize > MaxWalSize orelse case MaxEntries of
                                     undefined -> false;
                                     _ ->
                                         Count + 1 > MaxEntries
                                 end.

smallest_live_index(#conf{ra_log_snapshot_state_tid = Tid}, ServerUId) ->
    ra_log_snapshot_state:smallest(Tid, ServerUId).

update_ranges(Ranges, UId, MtTid = MT_TID, _SmallestIdx, AddSeq) ->
    case Ranges of
        #{UId := [{MT_TID, Seq0} | Seqs]} ->
            %% limit the old range by the add end start as in some resend
            %% cases we may have got back before the prior range.
            Seq = ra_seq:add(AddSeq, Seq0),
            Ranges#{UId => [{MtTid, Seq} | Seqs]};
        #{UId := Seqs} ->
            %% new Tid, need to add a new range record for this
            Ranges#{UId => [{MtTid, AddSeq} | Seqs]};
        _ ->
            Ranges#{UId => [{MtTid, AddSeq}]}
    end.

recover_entry(Names, UId, {Idx, _, _} = Entry, SmallestIdx,
              #recovery{mode = initial,
                        ranges = Ranges0,
                        writers = Writers,
                        tables = Tables} = State) ->
    Mt0 = case Tables of
              #{UId := M} -> M;
              _ ->
                  {ok, M} = ra_log_ets:mem_table_please(Names, UId),
                  M
          end,
    %% always use write_sparse as there is nothing to indicate in the wal
    %% data if an entry was written as such. this way we recover all writes
    %% so should be ok for all types of writes
    PrevIdx = case Writers of
                  #{UId := {in_seq, I}} ->
                      I;
                  _ ->
                      undefined
              end,
    case ra_mt:insert_sparse(Entry, PrevIdx, Mt0) of
        {ok, Mt1} ->
            Ranges = update_ranges(Ranges0, UId, ra_mt:tid(Mt1),
                                   SmallestIdx, [Idx]),
            {ok, State#recovery{ranges = Ranges,
                                writers = Writers#{UId => {in_seq, Idx}},
                                tables = Tables#{UId => Mt1}}};
        {error, Reason}
          when Reason =:= overwriting orelse
               Reason =:= limit_reached ->
            %% create successor memtable
            {ok, Mt1} = ra_log_ets:new_mem_table_please(Names, UId, Mt0),
            {retry, State#recovery{tables = Tables#{UId => Mt1},
                                   writers = maps:remove(UId, Writers)}};
        {error, gap_detected} ->
            ?ERROR("WAL recovery gap detected for ~ts when inserting into "
                   "mem table - index ~b, prev_idx ~w",
                   [UId, Idx, PrevIdx]),
            exit({gap_detected, UId, Idx, PrevIdx})
    end;
recover_entry(Names, UId, {Idx, Term, _}, SmallestIdx,
              #recovery{mode = post_boot,
                        ranges = Ranges0,
                        writers = Writers,
                        tables = Tables,
                        handed = Handed} = State) ->
    Mt0 = case Tables of
              #{UId := M} -> M;
              _ ->
                  {ok, M} = ra_log_ets:mem_table_please(Names, UId),
                  M
          end,
    %% find the tid for the given idxterm
    case ra_mt:tid_for(Idx, Term, Mt0) of
        undefined ->
            %% not found, this entry may already have been flushed
            %% skip, and reset ranges but update writers as we need to
            %% recover the last idx
            Ranges = maps:remove(UId, Ranges0),
            {ok, State#recovery{ranges = Ranges,
                                writers = Writers#{UId => {in_seq, Idx}},
                                tables = Tables#{UId => Mt0}}};
        Tid ->
            %% an entry written again into a later file (resent after a
            %% WAL failure) is flushed once: asked twice, the segment writer
            %% finds it gone the second time, as the server drops what it
            %% is told is in a segment, and exits with missing_index
            Ranges = case lists:any(fun (Seq) -> ra_seq:in(Idx, Seq) end,
                                    maps:get({UId, Tid}, Handed, [])) of
                         true ->
                             Ranges0;
                         false ->
                             update_ranges(Ranges0, UId, Tid,
                                           SmallestIdx, [Idx])
                     end,
            {ok, State#recovery{ranges = Ranges,
                                writers = Writers#{UId => {in_seq, Idx}},
                                tables = Tables#{UId => Mt0}}}
    end.

handle_trunc(_, false, _UId, _Idx, State) ->
    State;
handle_trunc(#conf{names = Names}, true, UId, Idx,
             #recovery{mode = Mode,
                       ranges = Ranges0,
                       writers = Writers,
                       tables = Tbls} = State) ->
    case Tbls of
        #{UId := Mt0} when Mode == initial ->
            %% only meddle with mem table data in initial mode
            {Specs, Mt} = ra_mt:set_first(Idx-1, Mt0),
            [begin
                 ok = ra_log_ets:execute_delete(Names, UId, Spec)
             end|| Spec <- Specs],
            Ranges = case Ranges0 of
                         #{UId := Seqs0} ->
                             Seqs = [{T, ra_seq:floor(Idx, Seq)}
                                     || {T, Seq} <- Seqs0],
                             Ranges0#{UId => Seqs};
                         _ ->
                             Ranges0
                     end,

            State#recovery{tables = Tbls#{UId => Mt},
                           writers = maps:remove(UId, Writers),
                           ranges = Ranges};
        _ ->
            State#recovery{writers = maps:remove(UId, Writers)}
    end.

named_cast(To, Msg) when is_pid(To) ->
    gen_batch_server:cast(To, Msg),
    {ok, To};
named_cast(Wal, Msg) ->
    case whereis(Wal) of
        undefined ->
            {error, wal_down};
        Pid ->
            named_cast(Pid, Msg)
    end.

