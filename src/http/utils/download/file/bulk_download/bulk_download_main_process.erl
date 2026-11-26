%%%--------------------------------------------------------------------
%%% @author Michal Stanisz
%%% @copyright (C) 2021 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%--------------------------------------------------------------------
%%% @doc
%%% This module is responsible for handling bulk download main process. 
%%% This process is responsible for reading files data and passing it on 
%%% to the connection process (abbreviated as Conn). All given files are 
%%% processed sequentially and if directory is encountered new `bulk_download_traverse` 
%%% is started for it. This traverse is responsible for informing main process about 
%%% files that are to be added to the tarball. 
%%% If connection process dies during download main process is being suspended up to 
%%% ?BULK_DOWNLOAD_RESUME_TIMEOUT milliseconds, to allow resuming of such download.
%%% Because some of data sent just before failure might have been lost main process buffers 
%%% ?MAX_BUFFER_SIZE of last sent bytes. Thanks to this it is possible to resend unreceived data.
%%% @end
%%%--------------------------------------------------------------------
-module(bulk_download_main_process).
-author("Michal Stanisz").


-include("modules/bulk_download/bulk_download.hrl").
-include("modules/datastore/datastore_runner.hrl").
-include("modules/fslogic/fslogic_common.hrl").
-include("modules/logical_file_manager/lfm.hrl").
-include_lib("ctool/include/errors.hrl").
-include_lib("ctool/include/logging.hrl").

-ifdef(TEST).
-compile(export_all).
-endif.

%% API
-export([start/6, resume/2, abort/1]).
-export([report_next_file/3, report_data_sent/2, report_traverse_done/1]).
-export([is_offset_allowed/2]).

-record(state, {
    id :: bulk_download:id(), % download code (stable across the whole download)
    traverse_incarnation = 0 :: non_neg_integer(),
    sent_bytes = 0 :: integer(),
    buffer = <<>> :: binary(),
    connection_pid :: pid(),
    tar_stream :: tar_utils:stream(),
    send_retry_delay = 100 :: time:millis(),
    symlink_resolution_policy = follow_external :: tree_traverse:symlink_resolution_policy(),
    root_dir_path :: file_meta:path() | undefined
}).

-type state() :: #state{}.


-define(TARBALL_DOWNLOAD_TRAVERSE_POOL_NAME, bulk_download_traverse:get_pool_name()).
-define(BULK_DOWNLOAD_RESUME_TIMEOUT, timer:seconds(op_worker:get_env(
    download_code_expiration_interval_seconds, 1800))).
% buffer cannot be smaller than tar stream internal buffer (32768 bytes)
-define(MAX_BUFFER_SIZE, (op_worker:get_env(max_download_buffer_size, 104857600) + 32768)).
-define(ABORT_TIMEOUT, timer:seconds(10)).
% separator between the download code and the traverse incarnation in the per-attempt traverse id;
-define(TRAVERSE_ID_SEP, <<"#">>).


%%%===================================================================
%%% API
%%%===================================================================

-spec start(bulk_download:id(), [lfm_attrs:file_attributes()], session:id(), pid(), boolean(),
    non_neg_integer()) -> {ok, pid()} | {error, term()}.
start(BulkDownloadId, FileAttrsList, SessionId, InitialConn, FollowSymlinks, TraverseIncarnation) ->
    case tree_traverse_session:setup_for_task(user_ctx:new(SessionId), BulkDownloadId) of
        ok -> {ok, spawn(fun() ->
            main(BulkDownloadId, FileAttrsList, SessionId, InitialConn, FollowSymlinks, TraverseIncarnation)
        end)};
        {error, _} = Error -> Error
    end.


-spec resume(pid(), non_neg_integer()) -> ok.
resume(MainPid, ResumeOffset) ->
    MainPid ! ?MSG_RESUMED(self(), ResumeOffset),
    ok.


-spec abort(pid()) -> non_neg_integer().
abort(MainPid) ->
    Ref = monitor(process, MainPid),
    MainPid ! ?MSG_ABORT(self()),
    receive
        {aborted, MainPid, TraverseIncarnation} ->
            % the old process exits immediately after replying; consume the imminent 'DOWN'
            receive {'DOWN', Ref, process, MainPid, _} -> ok
            after ?ABORT_TIMEOUT -> demonitor(Ref, [flush]) end,
            TraverseIncarnation;
        {'DOWN', Ref, process, MainPid, _Reason} ->
            % died before handing off its retry number (rare race) — fall back to 0
            0
    after ?ABORT_TIMEOUT ->
        demonitor(Ref, [flush]),
        error({bulk_download_abort_timeout, MainPid})
    end.


-spec report_data_sent(pid(), time:millis()) -> ok.
report_data_sent(MainPid, NewDelay) -> 
    MainPid ! ?MSG_DATA_SENT(NewDelay),
    ok.


-spec report_next_file(pid(), lfm_attrs:file_attributes(), file_meta:path()) -> ok.
report_next_file(MainPid, FileAttrs, RelativePath) ->
    MainPid ! ?MSG_NEXT_FILE(FileAttrs, RelativePath, self()),
    ok.


-spec report_traverse_done(pid()) -> ok.
report_traverse_done(MainPid) -> 
    MainPid ! ?MSG_DONE,
    ok.


-spec is_offset_allowed(pid(), non_neg_integer()) -> boolean().
is_offset_allowed(MainPid, Offset) ->
    MainPid ! ?MSG_CHECK_OFFSET(self(), Offset),
    receive
        Res -> Res
    after ?LOOP_TIMEOUT -> 
        false
    end.

%%%===================================================================
%%% Internal functions responsible for streaming file data
%%%===================================================================

%% @private
-spec main(bulk_download:id(), [lfm_attrs:file_attributes()], session:id(), pid(), boolean(),
    non_neg_integer()) -> no_return().
main(BulkDownloadId, FileAttrsList, SessionId, InitialConn, FollowSymlinks, TraverseIncarnation) ->
    bulk_download_task:save(BulkDownloadId, self(), SessionId),
    TarStream = tar_utils:open_archive_stream(#{gzip => false}),
    %% @TODO VFS-8882 - use preserve/follow_external in API
    SymlinkResolutionPolicy = case FollowSymlinks of
        true -> follow_external;
        false -> preserve
    end,
    State = #state{
        id = BulkDownloadId,
        traverse_incarnation = TraverseIncarnation,
        connection_pid = InitialConn,
        tar_stream = TarStream, 
        symlink_resolution_policy = SymlinkResolutionPolicy
    },
    {ok, UserId} = session:get_user_id(SessionId),
    {ok, UserCtx} = tree_traverse_session:acquire_for_task(UserId, ?TARBALL_DOWNLOAD_TRAVERSE_POOL_NAME, BulkDownloadId),
    #state{tar_stream = FinalTarStream} = UpdatedState = 
        handle_multiple_files(FileAttrsList, BulkDownloadId, UserCtx, State),
    #state{connection_pid = Conn} = FinalState =
        send_data(tar_utils:close_archive_stream(FinalTarStream), UpdatedState),
    tree_traverse_session:close_for_task(BulkDownloadId),
    Conn ! ?MSG_DONE,
    wait_for_conn_upon_finish(FinalState). % do not die yet, last chunk might have failed


%% @private
-spec handle_multiple_files([lfm_attrs:file_attributes()], bulk_download:id(), 
    user_ctx:ctx(), state()) -> state().
handle_multiple_files([], _BulkDownloadId, _UserCtx, State) -> 
    State;
handle_multiple_files(
    [#file_attr{guid = Guid, type = ?DIRECTORY_TYPE, name = Name} = FileAttrs | Tail],
    BulkDownloadId, UserCtx, State
) ->
    % Retrieve file path using root session as download can be performed in shared scope.
    % This value is used only for internal calculations and is never returned.
    RootDirPath = mi_file_tree:get_path(?ROOT_SESS_ID, ?FILE_REF(strip_share_guid(Guid))),
    UpdatedState = State#state{root_dir_path = RootDirPath},
    % add starting dir to the tarball here as traverse does not execute slave job on it
    {Bytes, UpdatedState2} = new_tar_file_entry(UpdatedState, FileAttrs, Name),
    UpdatedState3 = send_data(Bytes, UpdatedState2),
    TraverseId = traverse_id(UpdatedState3),
    % tree_traverse acquires the offline session by the traverse task_id, so it must be set up
    % under that id (not the download code). Each per-attempt/per-directory traverse gets its own.
    ok = tree_traverse_session:setup_for_task(UserCtx, TraverseId),
    bulk_download_traverse:start(
        TraverseId, UserCtx, Guid, State#state.symlink_resolution_policy, Name),
    FinalState = wait_for_traverse(UpdatedState3, user_ctx:get_session_id(UserCtx)),
    tree_traverse_session:close_for_task(TraverseId),
    % increment traverse_incarnation so each subsequent directory traverse gets a fresh, unique, deterministic id
    handle_multiple_files(Tail, BulkDownloadId, UserCtx,
        FinalState#state{traverse_incarnation = FinalState#state.traverse_incarnation + 1, root_dir_path = undefined});
handle_multiple_files(
    [#file_attr{type = ?REGULAR_FILE_TYPE, name = Name} = FileAttrs | Tail], 
    BulkDownloadId, UserCtx, State
) ->
    UpdatedState = stream_file(State, user_ctx:get_session_id(UserCtx), FileAttrs, Name),
    handle_multiple_files(Tail, BulkDownloadId, UserCtx, UpdatedState);
handle_multiple_files(
    [#file_attr{type = ?SYMLINK_TYPE, name = Name, guid = Guid} | Tail],
    BulkDownloadId, UserCtx, #state{symlink_resolution_policy = follow_external} = State
) ->
    SessId = user_ctx:get_session_id(UserCtx),
    % when starting download from symlink it should be considered external and therefore resolved
    case check_result(lfm:stat(SessId, #file_ref{guid = Guid, follow_symlink = true}, ?BULK_DOWNLOAD_ATTRS)) of
        {ok, ResolvedFileAttrs} ->
            handle_multiple_files([ResolvedFileAttrs#file_attr{name = Name} | Tail], BulkDownloadId, UserCtx, State);
        ignored ->
            handle_multiple_files(Tail, BulkDownloadId, UserCtx, State)
    end;
handle_multiple_files(
    [#file_attr{type = ?SYMLINK_TYPE, name = Name} = FileAttrs | Tail],
    BulkDownloadId, UserCtx, #state{symlink_resolution_policy = preserve} = State
) ->
    UpdatedState = stream_symlink(State, user_ctx:get_session_id(UserCtx), FileAttrs, Name),
    handle_multiple_files(Tail, BulkDownloadId, UserCtx, UpdatedState).


%% @private
-spec stream_file(state(), session:id(), lfm_attrs:file_attributes(),
    file_meta:path()) -> state().
stream_file(State, SessionId, FileAttrs, FileRelativePath) ->
    #file_attr{size = FileSize, guid = Guid} = FileAttrs,
    case check_result(lfm:monitored_open(SessionId, ?FILE_REF(Guid), read)) of
        {ok, FileHandle} ->
            {Bytes, UpdatedState} = new_tar_file_entry(State, FileAttrs, FileRelativePath),
            UpdatedState1 = send_data(Bytes, UpdatedState),
            Range = {0, FileSize - 1},
            StreamingCtx = file_content_streamer:build_ctx(FileHandle, FileSize),
            StreamingCtx2 = file_content_streamer:set_range_policy(StreamingCtx, strict),
            StreamingCtx3 = file_content_streamer:set_send_fun(StreamingCtx2, fun(Data, InFunState, _MaxReadBlocksCount, SendRetryDelay) ->
                DataSize = byte_size(Data),
                #state{tar_stream = TarStream} = InFunState,
                TarStream2 = tar_utils:append_to_file_content(TarStream, Data, DataSize),
                {BytesToSend, FinalTarStream} = tar_utils:flush_buffer(TarStream2),
                #state{send_retry_delay = NewDelay} = UpdatedInFunState =
                    send_data(BytesToSend, InFunState#state{tar_stream = FinalTarStream, send_retry_delay = SendRetryDelay}),
                {NewDelay, UpdatedInFunState}
            end),
            FinalState = try
                file_content_streamer:stream_bytes_range(StreamingCtx3, Range, UpdatedState1)
            catch throw:{error, _} = Error ->
                % the file's tar header, with its size, is already sent: the file can't be skipped
                BulkDownloadId = State#state.id,
                ?warning(?autoformat_with_msg("Bulk download aborted: reading a file failed",
                    [BulkDownloadId, Guid, Error])),
                finalize(UpdatedState1, {read_failed, Error})
            end,
            lfm:monitored_release(FileHandle),
            FinalState;
        ignored ->
            State;
        {error, _} = Error ->
            ?warning("Unexpected error during bulk download: ~tp. File ~tp will be ignored", [Error, Guid]),
            State
    end.


%% @private
-spec stream_symlink(state(), session:id(), lfm_attrs:file_attributes(), file_meta:path()) -> state().
stream_symlink(State, SessionId, FileAttrs, Path) ->
    #file_attr{guid = Guid} = FileAttrs,
    case check_result(lfm:read_symlink(SessionId, ?FILE_REF(Guid))) of
        {ok, LinkPath} ->
            {Bytes, UpdatedState} = new_tar_file_entry(State, FileAttrs, Path, LinkPath),
            send_data(Bytes, UpdatedState);
        ignored ->
            State;
        {error, _} = Error ->
            ?warning("Unexpected error during bulk download: ~tp. File ~tp will be ignored", [Error, Guid]),
            State
    end.


%% @private
-spec wait_for_traverse(state(), session:id()) -> state().
wait_for_traverse(State, SessionId) ->
    receive
        ?MSG_NEXT_FILE(#file_attr{type = ?REGULAR_FILE_TYPE} = FileAttrs, RelativePath, TraversePid) ->
            State2 = stream_file(State, SessionId, FileAttrs, RelativePath),
            TraversePid ! ?MSG_DONE,
            wait_for_traverse(State2, SessionId);
        ?MSG_NEXT_FILE(#file_attr{type = ?SYMLINK_TYPE} = FileAttrs, RelativePath, TraversePid) ->
            State2 = stream_symlink(State, SessionId, FileAttrs, RelativePath),
            TraversePid ! ?MSG_DONE,
            wait_for_traverse(State2, SessionId);
        ?MSG_NEXT_FILE(#file_attr{type = ?DIRECTORY_TYPE} = FileAttrs, RelativePath, TraversePid) ->
            {Bytes, State2} = new_tar_file_entry(State, FileAttrs, RelativePath),
            State3 = send_data(Bytes, State2),
            TraversePid ! ?MSG_DONE,
            wait_for_traverse(State3, SessionId);
        ?MSG_DONE -> 
            State
    end.


%% @private
-spec send_data(binary(), state()) -> state().
send_data(<<>>, State) -> State;
send_data(Data, #state{send_retry_delay = SendRetryDelay, connection_pid = Conn} = State) ->
    UpdatedState = update_sent_bytes_buffer(Data, State),
    Conn ! ?MSG_DATA_CHUNK(Data, SendRetryDelay),
    wait_for_conn(UpdatedState).


%% @private
-spec update_sent_bytes_buffer(binary(), state()) -> state().
update_sent_bytes_buffer(SentChunk, State) ->
    #state{sent_bytes = SentBytes, buffer = Buffer} = State,
    ChunkSize = byte_size(SentChunk),
    BufferSize = byte_size(Buffer),
    NewBuffer = case {ChunkSize > ?MAX_BUFFER_SIZE, ChunkSize + BufferSize > ?MAX_BUFFER_SIZE} of
        {true, _} -> binary:part(SentChunk, ChunkSize, -?MAX_BUFFER_SIZE);
        {false, true} -> binary:part(<<Buffer/binary, SentChunk/binary>>, ChunkSize + BufferSize, -?MAX_BUFFER_SIZE);
        {false, false} -> <<Buffer/binary, SentChunk/binary>>
    end,
    State#state{sent_bytes = SentBytes + ChunkSize, buffer = NewBuffer}.


%% @private
-spec new_tar_file_entry(state(), lfm_attrs:file_attributes(), file_meta:path()) ->
    {binary(), state()}.
new_tar_file_entry(TarStream, FileAttrs, FileRelativePath) ->
    new_tar_file_entry(TarStream, FileAttrs, FileRelativePath, undefined).


%% @private
-spec new_tar_file_entry(state(), lfm_attrs:file_attributes(), file_meta:path(), 
    file_meta_symlinks:symlink() | undefined) -> {binary(), state()}.
new_tar_file_entry(#state{tar_stream = TarStream, root_dir_path = RootDirPath} = State, FileAttrs, FileRelativePath, SymlinkValue) ->
    #file_attr{mode = Mode, mtime = MTime, type = Type, size = FileSize, guid = Guid} = FileAttrs,
    FinalMode = case {file_id:is_share_guid(Guid), Type} of
        {true, ?REGULAR_FILE_TYPE} -> ?DEFAULT_FILE_PERMS;
        {true, ?DIRECTORY_TYPE} -> ?DEFAULT_DIR_PERMS;
        {_, _} -> Mode
    end,
    TypeSpec = case Type of
        ?DIRECTORY_TYPE -> ?DIRECTORY_TYPE;
        ?REGULAR_FILE_TYPE -> ?REGULAR_FILE_TYPE;
        ?SYMLINK_TYPE -> 
            Depth = length(filename:split(FileRelativePath)),
            {?SYMLINK_TYPE, build_internal_symlink_value(RootDirPath, SymlinkValue, Depth)}
    end,
    UpdatedTarStream = tar_utils:new_file_entry(
        TarStream, FileRelativePath, utils:ensure_defined(FileSize, 0), FinalMode, MTime, TypeSpec),
    {Bytes, FinalTarStream} = tar_utils:flush_buffer(UpdatedTarStream),
    {Bytes, State#state{tar_stream = FinalTarStream}}.


%%%===================================================================
%%% Communication with connection process
%%%===================================================================

%% @private
-spec wait_for_conn(state()) -> state().
wait_for_conn(#state{id = Id} = State) ->
    receive
        ?MSG_ABORT(From) ->
            From ! {aborted, self(), State#state.traverse_incarnation},
            finalize(State, aborted);
        ?MSG_DATA_SENT(NewDelay) ->
            State#state{send_retry_delay = NewDelay};
        ?MSG_CHECK_OFFSET(NewConn, Offset) ->
            NewConn ! is_offset_within_buffer_bounds(State, Offset),
            wait_for_conn(State);
        ?MSG_RESUMED(NewConn, ResumeOffset) ->
            UpdatedState = handle_resume(State, NewConn, ResumeOffset),
            wait_for_conn(UpdatedState)
    after ?BULK_DOWNLOAD_RESUME_TIMEOUT ->
        file_download_code:remove(Id),
        bulk_download_task:delete(Id),
        finalize(State, resume_timeout)
    end.


%% @private
-spec wait_for_conn_upon_finish(state()) -> no_return().
wait_for_conn_upon_finish(State) ->
    #state{connection_pid = NewConn} = UpdatedState = wait_for_conn(State),
    NewConn ! ?MSG_DONE,
    wait_for_conn_upon_finish(UpdatedState).


%% @private
-spec handle_resume(state(), pid(), non_neg_integer()) -> state().
handle_resume(State, NewConn, ResumeOffset) ->
    UpdatedState = State#state{connection_pid = NewConn},
    case resend_unreceived_data(UpdatedState, ResumeOffset) of
        true ->
            ok;
        false ->
            BulkDownloadId = State#state.id,
            ?warning(?autoformat_with_msg("Bulk download can't resume: the data at the offset "
                "is no longer buffered", [BulkDownloadId, ResumeOffset])),
            NewConn ! ?MSG_ERROR
    end,
    UpdatedState.


%% @private
-spec resend_unreceived_data(state(), non_neg_integer()) -> boolean().
resend_unreceived_data(State, ResumeOffset) ->
    #state{
        connection_pid = Conn, 
        buffer = Buffer, 
        sent_bytes = SentBytes, 
        send_retry_delay = SendRetryDelay
    } = State,
    BufferSize = byte_size(Buffer),
    case is_offset_within_buffer_bounds(State, ResumeOffset) of
        true -> 
            BytesToResend = binary:part(Buffer, BufferSize, ResumeOffset - SentBytes),
            Conn ! ?MSG_DATA_CHUNK(BytesToResend, SendRetryDelay),
            true;
        false -> 
            false
    end.


%%%===================================================================
%%% Helper functions
%%%===================================================================

%% @private
-spec is_offset_within_buffer_bounds(state(), non_neg_integer()) -> boolean().
is_offset_within_buffer_bounds(#state{buffer = Buffer, sent_bytes = SentBytes}, Offset) ->
    BufferSize = byte_size(Buffer),
    Offset =< SentBytes andalso Offset > (SentBytes - BufferSize).


%% @private
-spec finalize(state(), Reason :: term()) -> no_return().
finalize(#state{tar_stream = TarStream} = State, Reason) ->
    traverse:cancel(bulk_download_traverse:get_pool_name(), traverse_id(State)),
    % tar stream could have already been closed, so crash here is expected
    catch tar_utils:close_archive_stream(TarStream),
    % on a shutdown the connection process aborts its stream with no log of its own
    exit({shutdown, Reason}).


%% @private
-spec traverse_id(state()) -> bulk_download:id().
traverse_id(#state{id = Id, traverse_incarnation = TraverseIncarnation}) ->
    <<Id/binary, (?TRAVERSE_ID_SEP)/binary, (integer_to_binary(TraverseIncarnation))/binary>>.


%% @private
-spec check_result({ok, term()} | {error, term()}) -> {ok, term()} | {error, term()} | ignored.
check_result({ok, _} = Result) -> Result;
check_result({error, ?ENOENT}) -> ignored;
check_result({error, ?EPERM}) -> ignored;
check_result({error, ?EACCES}) -> ignored;
check_result({error, _} = Error) -> Error.


%% @private
-spec build_internal_symlink_value(file_meta:path() | undefined, file_meta_symlinks:symlink(), 
    pos_integer()) -> file_meta_symlinks:symlink().
build_internal_symlink_value(undefined, SymlinkValue, _SymlinkFileDepth) ->
    % downloading symlink with option follow_symlinks = false
    SymlinkValue;
build_internal_symlink_value(RootDirAbsPath, SymlinkValue, SymlinkFileDepth) ->
    [_Sep, _SpaceName | RootDirPathTokens] = filename:split(RootDirAbsPath),
    %% @TODO VFS-8938 - properly handle symlink relative value
    [_SpacePrefix | SymlinkValueTokens] = filename:split(SymlinkValue),
    case filepath_utils:is_descendant(filename:join(SymlinkValueTokens), filename:join(RootDirPathTokens)) of
        {true, RelPath} ->
            % subtract 2 from Depth for RootDirName and SymlinkFileName
            filename:join(lists:duplicate(SymlinkFileDepth - 2, <<"../">>) ++ [RelPath]);
        false ->
            SymlinkValue
    end.


%% @private
-spec strip_share_guid(file_id:file_guid()) -> file_id:file_guid().
strip_share_guid(Guid) ->
    {FileUuid, SpaceId, _} = file_id:unpack_share_guid(Guid),
    file_id:pack_guid(FileUuid, SpaceId).