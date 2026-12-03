%%%--------------------------------------------------------------------
%%% @author Tomasz Lichon
%%% @copyright (C) 2016 ACK CYFRONET AGH
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%--------------------------------------------------------------------
%%% @doc
%%% Rtransfer config and start.
%%% @end
%%%--------------------------------------------------------------------
-module(rtransfer_config).
-author("Tomasz Lichon").

-include("global_definitions.hrl").
-include("modules/fslogic/fslogic_common.hrl").
-include("modules/rtransfer/rtransfer.hrl").
-include("modules/datastore/datastore_models.hrl").
-include("proto/oneprovider/rtransfer_messages.hrl").
-include("proto/oneclient/server_messages.hrl").
-include_lib("ctool/include/logging.hrl").


-define(MOCK, op_worker:get_env(rtransfer_mock, false)).

%% API
-export([start_rtransfer/0, restart_link/0, fetch/6]).
-export([get_nodes/1, open/2, fsync/1, close/1, auth_request/2, get_connection_secret/2]).
-export([add_storage/1, add_storages/0, ensure_storages_registered_on_this_node/0, generate_secret/2]).
-export([get_local_ip_and_port/0]).

%% Dialyzer doesn't find the behaviour
%-behaviour(rtransfer_link_callback).

%%%===================================================================
%%% API
%%%===================================================================

%%--------------------------------------------------------------------
%% @doc
%% Start rtransfer server
%% @end
%%--------------------------------------------------------------------
-spec start_rtransfer() -> {ok, pid()}.
start_rtransfer() ->
    prepare_ssl_opts(),
    prepare_graphite_opts(),
    {ok, RtransferPid} = rtransfer_link_sup:start_link(no_cluster),
    rtransfer_link:set_provider_nodes([node()], ?MODULE),
    ok = add_storages(),
    {ok, RtransferPid}.

%%--------------------------------------------------------------------
%% @doc
%% Restarts only `link` native application, forcing a reload of
%% certificates and state. Ongoing tasks will be briefly interrupted
%% but then resumed. Waits until 'rtransfer_link_port' and 'rtransfer_link'
%% gen servers are up and running.
%% @end
%%--------------------------------------------------------------------
-spec restart_link() -> ok.
restart_link() ->
    prepare_ssl_opts(),
    prepare_graphite_opts(),
    rtransfer_link_port:restart().

%%--------------------------------------------------------------------
%% @doc
%% Realizes a given fetch request.
%% NotifyFun is called on every request update. CompleteFun is called
%% with result of the fetch.
%% @end
%%--------------------------------------------------------------------
-spec fetch(rtransfer_link_request:t(), rtransfer_link:notify_fun(),
            rtransfer_link:on_complete_fun(), TransferId :: binary(),
            SpaceId :: binary(), FileGuid :: binary()) ->
                   {ok, reference()} | {error, Reason :: any()}.
fetch(Request, NotifyFun, CompleteFun, TransferId, SpaceId, FileGuid) ->
    case ?MOCK of
        true ->
            #{offset := O, size := S} = Request,
            Ref = make_ref(),
            NotifyFun(Ref, O, S),
            CompleteFun(Ref, {ok, ok}),
            {ok, Ref};
        _ ->
            TransferData = erlang:term_to_binary({TransferId, SpaceId, FileGuid}),
            fetch(Request, TransferData, NotifyFun, CompleteFun, 3)
    end.

%%--------------------------------------------------------------------
%% @doc
%% Returns a list of node addresses for a given provider.
%% @end
%%--------------------------------------------------------------------
-spec get_nodes(ProviderId :: binary()) -> [rtransfer_link:address()].
get_nodes(ProviderId) ->
    {ok, Nodes} = provider_logic:get_nodes(ProviderId),
    {ok, RtransferPort} = provider_logic:get_rtransfer_port(ProviderId),
    [{Hostname, RtransferPort} || Hostname <- Nodes].

%%--------------------------------------------------------------------
%% @doc
%% Opens a file.
%% @end
%%--------------------------------------------------------------------
-spec open(FileUUID :: binary(), read | write) ->
    {ok, Handle :: term()} | {error, Reason :: any()}.
open(FileGuid, _OpenFlag) ->
    % TODO VFS-4412 - delete second arg and change name
    sd_utils:create_deferred(file_ctx:new_by_guid(FileGuid)),
    {ok, undefined}.

%%--------------------------------------------------------------------
%% @doc
%% Calls fsync on a file handle opened with {@link open/2}.
%% @end
%%--------------------------------------------------------------------
-spec fsync(Handle :: term()) -> any().
fsync(_Handle) ->
    % TODO VFS-4412 - delete callback
    ok.

%%--------------------------------------------------------------------
%% @doc
%% Releases a file handle opened with {@link open/2}.
%% @end
%%--------------------------------------------------------------------
-spec close(Handle :: term()) -> any().
close(_Handle) ->
    % TODO VFS-4412 - delete callback
    ok.

%%--------------------------------------------------------------------
%% @doc
%% Authorize a transfer of a specific file.
%% @end
%%--------------------------------------------------------------------
-spec auth_request(TransferData :: binary(), ProviderId :: binary()) ->
                          false | {storage:id(), helpers:file_id(), fslogic_worker:file_guid()}.
auth_request(TransferData, ProviderId) ->
    try
        %% TransferId is not verified because provider could've created the transfer
        %% if it wanted to. Plus, the transfer will most often start before the
        %% transfer document is created.
        {_TransferId, SpaceId, FileGuid} = erlang:binary_to_term(TransferData, [safe]),

        SpaceDoc = case space_logic:get(?ROOT_SESS_ID, SpaceId) of
            {ok, SD} -> SD;
            {error, Reason} -> throw({error, {cannot_get_space_document, SpaceId, Reason}})
        end,

        case space_logic:is_supported_by(SpaceDoc, ProviderId) of
            true -> ok;
            false -> throw({error, space_not_supported_by_remote_provider, SpaceId})
        end,

        case space_logic:is_supported_locally(SpaceDoc) of
            true -> ok;
            false -> throw({error, space_not_supported_by_local_provider, SpaceId})
        end,

        case file_id:guid_to_space_id(FileGuid) of
            SpaceId -> ok;
            _ -> throw({error, {invalid_file_guid, FileGuid}})
        end,

        FileCtx = file_ctx:new_by_guid(FileGuid),
        Loc = file_ctx:get_local_file_location_doc_const(FileCtx, false),
        #document{value =
                      #file_location{storage_id = StorageId,
                                     storage_file_id = StorageFileId}} = Loc,

        {StorageId, StorageFileId, FileGuid}
    catch
        _:Err:Stacktrace ->
            ?error_stacktrace("Auth providerid=~tp failed due to ~tp", [ProviderId, Err], Stacktrace),
            false
    end.

%%--------------------------------------------------------------------
%% @doc
%% Asks a remote provider for its connection secret needed to
%% authenticate. Provides the remote with our own secret so that the
%% authentication can be mutual.
%% @end
%%--------------------------------------------------------------------
-spec get_connection_secret(ProviderId :: binary(),
                            rtransfer_link:address()) ->
                                   {MySecret :: binary(), PeerSecret :: binary()}.
get_connection_secret(ProviderId, {_Host, _Port}) ->
    SessId = session_utils:get_provider_session_id(outgoing, ProviderId),
    MySecret = do_generate_secret(),
    Request = #generate_rtransfer_conn_secret{secret = MySecret},
    {ok, #server_message{message_body = #rtransfer_conn_secret{secret = PeerSecret}}} =
        communicator:communicate_with_provider(SessId, Request),
    {MySecret, PeerSecret}.

%%--------------------------------------------------------------------
%% @doc
%% Hands rtransfer on every cluster node the storage's current helper params,
%% which it keeps cached per storage.
%%
%% Deliberately best effort - a failure is reported to the logs and nothing
%% else. Every caller is propagating a change that is already persisted and
%% that none of them can take back, so there is nothing to be gained by
%% answering with an error:
%%   * it is a multicall, so it can take on some nodes and fail on others -
%%     there is no single outcome to report faithfully;
%%   * the storage update runs it inside a saga step, which must not report
%%     anything it did after its own write (see
%%     storage_updater:execute_saga/2), and repeating that update would not
%%     even retry it - the diff would come out empty and the step be skipped;
%%   * the storage creation runs it after both stores already hold the new
%%     storage, with no compensation left to undo them.
%% A node that did not take the change converges on the next periodic storages
%% check - see ensure_storages_registered_on_this_node/0.
%% @end
%%--------------------------------------------------------------------
-spec add_storage(storage:id()) -> ok.
add_storage(StorageId) ->
    % both an error and an exception are reported by the callee
    ?catch_exceptions(add_storage(StorageId, consistent_hashing:get_all_nodes())),
    ok.

%%--------------------------------------------------------------------
%% @doc
%% Adds all provider storages to rtransfer.
%% @end
%%--------------------------------------------------------------------
-spec add_storages() -> ok.
add_storages() ->
    {ok, StorageIds} = get_storages(10),
    lists:foreach(fun add_storage/1, StorageIds).

%%--------------------------------------------------------------------
%% @doc
%% Makes sure this node's rtransfer holds the current helper params of every
%% storage known locally. rtransfer ignores a registration carrying the params
%% it already has, so repeating this is cheap.
%% It is what makes the best effort of add_storage/1 good enough - a node that
%% was unreachable when a storage changed would otherwise keep reaching it with
%% the previous params until the provider reconnects to Onezone or is restarted.
%% @end
%%--------------------------------------------------------------------
-spec ensure_storages_registered_on_this_node() -> ok.
ensure_storages_registered_on_this_node() ->
    {ok, AllStorages} = storage:get_all(),

    lists:foreach(fun(StorageData) ->
        % any error is reported by the callee
        ?catch_exceptions(add_storage(storage:get_id(StorageData), [node()]))
    end, AllStorages).

%%--------------------------------------------------------------------
%% @doc
%% Generates this provider's connection secret needed for a client
%% rtransfer to establish new connections to this rtransfer.
%% @end
%%--------------------------------------------------------------------
-spec generate_secret(ProviderId :: binary(), PeerSecret :: binary()) -> binary().
generate_secret(ProviderId, PeerSecret) ->
    MySecret = do_generate_secret(),
    {NodesAns, BadNodes} = utils:rpc_multicall(consistent_hashing:get_all_nodes(),
                                  rtransfer_link, allow_connection,
                                  [ProviderId, MySecret, PeerSecret, 60000]),
    BadNodes =/= [] andalso
        ?error("Failed to allow rtransfer connection from ~tp on nodes ~w",
               [ProviderId, BadNodes]),
    FilteredNodesAns = lists:filter(fun
        (#{<<"done">> := true}) -> false;
        (_) -> true
    end, NodesAns),
    FilteredNodesAns =/= [] andalso
        ?error("Failed to allow rtransfer connection from ~tp~nrpc answer: ~tp", [ProviderId, NodesAns]),
    MySecret.

%%--------------------------------------------------------------------
%% @doc
%% Generates this provider's connection secret needed for a client
%% rtransfer to establish new connections to this rtransfer.
%% @end
%%--------------------------------------------------------------------
-spec get_local_ip_and_port() -> {IP :: inet:ip4_address(), Port :: 0..65535}.
get_local_ip_and_port() ->
    IP = node_manager:get_ip_address(),
    Port = ?RTRANSFER_PORT,
    {IP, Port}.

%%%===================================================================
%%% Internal functions
%%%===================================================================

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Adds storage to rtransfer on the given nodes.
%% @end
%%--------------------------------------------------------------------
-spec add_storage(storage:id(), [node()]) -> ok | errors:error().
add_storage(StorageId, Nodes) ->
    HelperSpec = storage:get_helper_spec(StorageId),
    CredentialsParams = helper_spec:get_credentials(HelperSpec),
    {ok, HelperParams} = helper_spec:build_helper_params(HelperSpec, CredentialsParams),
    HelperName = helper_spec:get_name(HelperSpec),

    case utils:rpc_multicall(
        Nodes, rtransfer_link, add_storage, [StorageId, HelperName, maps:to_list(HelperParams)]
    ) of
        {GatheredResults, []} ->
            case lists:filter(fun(R) -> R =/= ok end, GatheredResults) of
                [] ->
                    ok;
                _ErrorResults ->
                    ?report_internal_server_error(?autoformat_with_msg(
                        "There were errors while adding storage to rtransfer; until the next "
                        "periodic storages check, transfers handled by those nodes may reach "
                        "the storage with the previously registered params",
                        [StorageId, Nodes, GatheredResults]
                    ))
            end;
        {_, BadNodes} ->
            ?report_internal_server_error(?autoformat_with_msg(
                "Failed to call some nodes to add storage to rtransfer; until the next periodic "
                "storages check, transfers handled by those nodes may reach the storage with "
                "the previously registered params",
                [StorageId, BadNodes]
            ))
    end.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Generates a 64-byte random secret.
%% @end
%%--------------------------------------------------------------------
-spec do_generate_secret() -> binary().
do_generate_secret() ->
    RealSecret = crypto:strong_rand_bytes(32),
    PaddingSize = (64 - byte_size(RealSecret)) * 8,
    <<RealSecret/binary, 0:PaddingSize>>.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Sets application environment for rtransfer_link to use SSL with
%% provider's certs.
%% @end
%%--------------------------------------------------------------------
-spec prepare_ssl_opts() -> any().
prepare_ssl_opts() ->
    OriginalSSLOpts = application:get_env(rtransfer_link, ssl, []),
    case proplists:get_value(use_ssl, OriginalSSLOpts, true) of
        true ->
            KeyFile = op_worker:get_env(web_key_file),
            CABundle = make_ca_bundle(),
            CertBundle = make_cert_bundle(),
            Opts = [{use_ssl, true}, {cert_path, CertBundle}, {key_path, KeyFile} |
                    [{ca_path, CABundle} || CABundle /= false]],
            application:set_env(rtransfer_link, ssl, Opts, [{persistent, true}]);
        false ->
            ok
    end.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Creates a bundle file from all CA certificates in the cacerts dir.
%% @end
%%--------------------------------------------------------------------
-spec make_ca_bundle() -> file:filename() | false.
make_ca_bundle() ->
    CADir = oz_plugin:get_cacerts_dir(),
    {ok, CertPems} = file_utils:read_files({dir, CADir}),
    write_certs_to_temp(CertPems).

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Creates a bundle file from this providers' certificate and chain.
%% @end
%%--------------------------------------------------------------------
-spec make_cert_bundle() -> file:filename().
make_cert_bundle() ->
    CertFile = op_worker:get_env(web_cert_file),
    ChainFile = op_worker:get_env(web_cert_chain_file),
    {ok, Cert} = file:read_file(CertFile),
    Contents =
        case file:read_file(ChainFile) of
            {ok, Chain} -> [Cert, Chain];
            Error ->
                ?warning("Error reading certificate chain in path ~tp: ~tp. "
                         "rtransfer will use cert only", [ChainFile, Error]),
                [Cert]
        end,
    Filename = write_certs_to_temp(Contents),
    true = is_list(Filename),
    Filename.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Creates a temporary file populated with given contents.
%% @end
%%--------------------------------------------------------------------
-spec write_certs_to_temp(Contents :: [binary()]) -> file:filename() | false.
write_certs_to_temp(Contents) ->
    case lists:flatmap(fun public_key:pem_decode/1, Contents) of
        [] -> false;
        Ders ->
            TempPath = string:trim(os:cmd("mktemp")),
            OutData = public_key:pem_encode(Ders),
            ok = file:write_file(TempPath, OutData),
            TempPath
    end.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Sets application environment for rtransfer_link to use graphite
%% connection with provider's settings.
%% @end
%%--------------------------------------------------------------------
-spec prepare_graphite_opts() -> any().
prepare_graphite_opts() ->
    case op_worker:get_env(integrate_with_graphite, false) of
        false -> ok;
        true ->
            case op_worker:get_env(graphite_api_key, undefined) of
                {ok, Bin} when is_binary(Bin) andalso byte_size(Bin) > 0 ->
                    ?error("rtransfer_link doesn't support graphite access with API key", []);
                _ ->
                    Host = op_worker:get_env(graphite_host),
                    Port = op_worker:get_env(graphite_port),
                    Prefix = op_worker:get_env(graphite_prefix),
                    NewPrefix = unicode:characters_to_list(Prefix) ++ "-rtransfer.link",
                    Url = "http://" ++ unicode:characters_to_list(Host) ++ ":" ++
                        integer_to_list(Port),
                    Opts = [{graphite_url, Url}, {graphite_namespace_prefix, NewPrefix}],
                    application:set_env(rtransfer_link, monitoring, Opts)
            end
    end.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Calls fetch on rtransfer_link.
%% @end
%%--------------------------------------------------------------------
-spec fetch(rtransfer_link_request:t(), binary(), rtransfer_link:notify_fun(),
    rtransfer_link:on_complete_fun(), non_neg_integer()) ->
    {ok, reference()} | {error, Reason :: any()}.
fetch(_Request, _TransferData, _NotifyFun, _CompleteFun, 0) ->
    {error, rtransfer_link_internal_error};
fetch(Request, TransferData, NotifyFun, CompleteFun, RetryNum) ->
    try
        rtransfer_link:fetch(Request, TransferData, NotifyFun, CompleteFun)
    catch
        %% The process we called was already terminating because of idle timeout,
        %% there's nothing to worry about.
        exit:{{shutdown, timeout}, _} ->
            ?warning("Rtransfer fetch failed because of a timeout, "
            "retrying with a new one"),
            fetch(Request, TransferData, NotifyFun, CompleteFun, RetryNum - 1);
        _:{noproc, _} ->
            ?warning("Rtransfer fetch failed because of noproc, "
            "retrying with a new one"),
            fetch(Request, TransferData, NotifyFun, CompleteFun, RetryNum - 1);
        exit:{normal, _} ->
            ?warning("Rtransfer fetch failed because of exit:normal, "
            "retrying with a new one"),
            fetch(Request, TransferData, NotifyFun, CompleteFun, RetryNum - 1)
    end.

%%--------------------------------------------------------------------
%% @private
%% @doc
%% Get storages list. Retry if needed.
%% @end
%%--------------------------------------------------------------------
-spec get_storages(non_neg_integer()) -> {ok, [storage:id()]} | {error, term()}.
get_storages(Retries) ->
    Result = case {provider_logic:get_storages(), Retries} of
        {{ok, StorageIds}, _} ->
            % Mitigation of a race condition; if this function is called when
            % a storage is being added, for some time it may be already
            % created in Onezone but its local counterpart not yet set up.
            case lists:dropwhile(fun storage:exists/1, StorageIds) of
                [] ->
                    {ok, StorageIds};
                _ when Retries > 0 ->
                    retry;
                [FirstBadStorage | _] ->
                    ?critical("Cannot find local configuration for storage ~ts", [FirstBadStorage]),
                    ?ERR_INTERNAL_SERVER_ERROR(?err_ctx(), undefined)
            end;
        {?ERR_UNREGISTERED_ONEPROVIDER, 0} ->
            {ok, []};
        {?ERR_NO_CONNECTION_TO_ONEZONE(_), 0} ->
            {ok, []}; % will be called again when connection is established
        {{error, _} = Error, 0} ->
            ?critical("Unexpected error when fetching the list of storages: ~tp", [Error]),
            Error;
        _ ->
            retry
    end,
    case Result of
        retry ->
            timer:sleep(500),
            get_storages(Retries - 1);
        FinalResult ->
            FinalResult
    end.
