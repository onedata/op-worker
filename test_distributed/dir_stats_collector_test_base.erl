%%%-------------------------------------------------------------------
%%% @author Michal Wrzeszcz
%%% @copyright (C) 2022 ACK CYFRONET AGH
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% Tests of dir_stats_collector to be used with different environments
%%% @end
%%%-------------------------------------------------------------------
-module(dir_stats_collector_test_base).
-author("Michal Wrzeszcz").


% This module indirectly includes eunit.hrl, whose parse transform would
% otherwise auto-export every arity 0 function named *_test - clashing with
% the export list below.
-define(EUNIT_NOAUTO, 1).

-include("modules/dir_stats_collector/dir_size_stats.hrl").
-include("modules/fslogic/fslogic_common.hrl").
-include("modules/logical_file_manager/lfm.hrl").
-include_lib("cluster_worker/include/modules/datastore/datastore_time_series.hrl").
-include_lib("cluster_worker/include/time_series/browsing.hrl").
-include_lib("ctool/include/test/test_utils.hrl").
-include_lib("ctool/include/errors.hrl").


-export([basic_test/1, hardlinks_test/1, multiprovider_hardlinks_test/1,
    multiprovider_hardlinks_concurrent_references_test/1, multiprovider_hardlinks_remote_deletion_race_test/1,
    multiprovider_hardlinks_stale_main_reinit_race_test/1,
    multiprovider_hardlinks_lost_reference_changes_test/1, multiprovider_remote_deletion_of_opened_file_test/1,
    multiprovider_hardlinks_deletion_concurrent_with_deregistration_test/1,
    multiprovider_test/1, multiprovider_trash_test/1, transfer_after_enabling_test/1,
    enabling_for_empty_space_test/1, enabling_for_not_empty_space_test/1, enabling_large_dirs_test/1,
    enabling_during_writing_test/1, race_with_file_adding_test/1, race_with_file_writing_test/1,
    race_with_subtree_adding_test/1, race_with_subtree_filling_with_data_test/1,
    race_with_file_adding_to_large_dir_test/1,
    multiple_status_change_test/1, adding_file_when_disabled_test/1,
    restart_test/1, parallel_write_test/4, local_opened_file_deletion_closing_race_base/2]).
-export([init/1, init_and_enable_for_new_space/1, teardown/1, teardown/3]).
-export([verify_dir_on_provider_creating_files/3]).
% TODO VFS-9148 - extend tests


% For multiprovider test, one provider creates files and fills them with data,
% second reads some data and deletes files
-define(PROVIDER_CREATING_FILES_NODES_SELECTOR, workers1).
-define(PROVIDER_DELETING_FILES_NODES_SELECTOR, workers2).
-define(EMPTY_P2_CHECK_SELECTORS,
    [?PROVIDER_CREATING_FILES_NODES_SELECTOR, {empty_provider, ?PROVIDER_DELETING_FILES_NODES_SELECTOR}]).

-define(PHYSICAL_SIZE_VALUE(Selector, BytesWritten),
    case Selector of
        {empty_provider, _} -> 0;
        % initially the files are not replicated - all blocks are located on the creating provider
        {initial_size_on_provider, ?PROVIDER_DELETING_FILES_NODES_SELECTOR} -> 0;
        _ -> BytesWritten
    end
).
-define(PHYSICAL_SIZE_KEY(Config, Selector),
    ?PHYSICAL_SIZE((lfm_test_utils:get_user1_first_storage_id(Config, get_config_nodes_selector(Selector))))).

-define(ATTEMPTS, 60).

%%%===================================================================
%%% Test functions
%%%===================================================================

basic_test(Config) ->
    % TODO VFS-8835 - test rename
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    TmpDirGuid = tmp_dir:guid(SpaceId),
    {ok, NotCountedDirGuid} = ?assertMatch({ok, _},
        lfm_proxy:mkdir(Worker, SessId, TmpDirGuid, ?RAND_STR(), undefined)),

    create_initial_file_tree_and_fill_files(Config, op_worker_nodes, enabled),
    check_initial_dir_stats(Config, op_worker_nodes),
    check_update_times(Config, [op_worker_nodes]),

    check_dir_stats(Config, op_worker_nodes, TmpDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 0,
        ?DIR_COUNT => 2, % includes dir for opened deleted dirs (created with space)
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 0
    }),

    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(NotCountedDirGuid))),
    check_dir_stats(Config, op_worker_nodes, TmpDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 0,
        ?DIR_COUNT => 1, % includes dir for opened deleted dirs (created with space)
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 0
    }),

    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),
    {ok, GuidsAndNames} = ?assertMatch({ok, _}, lfm_proxy:get_children(Worker, SessId, ?FILE_REF(SpaceDirGuid), 0, 100)),

    lists:foreach(fun({Guid, _}) ->
        {ok, ChildrenGuidsAndNames} = ?assertMatch({ok, _}, lfm_proxy:get_children(Worker, SessId, ?FILE_REF(Guid), 0, 100)),
        lists:foreach(fun({ChildGuid, _}) ->
            ?assertEqual(ok, lfm_proxy:rm_recursive(Worker, SessId, {uuid, file_id:guid_to_uuid(ChildGuid)}))
        end, ChildrenGuidsAndNames),

        check_dir_stats(Config, op_worker_nodes, Guid, #{
            ?REG_FILE_AND_LINK_COUNT => 0,
            ?DIR_COUNT => 0,
            ?FILE_ERROR_COUNT => 0,
            ?DIR_ERROR_COUNT => 0,
            ?VIRTUAL_SIZE => 0,
            ?LOGICAL_SIZE => 0,
            ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 0
        }),

        ?assertEqual(ok, lfm_proxy:rm_recursive(Worker, SessId, {uuid, file_id:guid_to_uuid(Guid)}))
    end, GuidsAndNames),

    check_dir_stats(Config, op_worker_nodes, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 0,
        ?DIR_COUNT => 0,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 0
    }),

    check_dir_stats(Config, op_worker_nodes, trash_dir:guid(SpaceId), #{
        ?REG_FILE_AND_LINK_COUNT => 0,
        ?DIR_COUNT => 0,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 0
    }).


hardlinks_test(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    hardlinks_basic_test_base(Config, Worker, Worker, [op_worker_nodes]),
    hardlinks_advanced_test_base(Config, Worker, Worker, [op_worker_nodes], [op_worker_nodes]),
    hardlinks_open_close_test_base(Config, Worker, Worker, [op_worker_nodes]),
    hardlinks_close_right_after_deletion_test_base(Config, Worker, Worker, [op_worker_nodes]),
    hardlinks_chain_test_base(Config, Worker, Worker, [op_worker_nodes]).


multiprovider_hardlinks_test(Config) ->
    ct:print("Write on creator test"),
    [NodeP1 | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    [NodeP2 | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    EmptyP1CheckSelectors = [{empty_provider, ?PROVIDER_CREATING_FILES_NODES_SELECTOR}, ?PROVIDER_DELETING_FILES_NODES_SELECTOR],
    EmptyP2CheckSelectors = [?PROVIDER_CREATING_FILES_NODES_SELECTOR, {empty_provider, ?PROVIDER_DELETING_FILES_NODES_SELECTOR}],

    hardlinks_basic_test_base(Config, NodeP1, NodeP1, EmptyP2CheckSelectors),
    hardlinks_advanced_test_base(Config, NodeP1, NodeP1, EmptyP2CheckSelectors, EmptyP2CheckSelectors),
    hardlinks_open_close_test_base(Config, NodeP1, NodeP1, EmptyP2CheckSelectors),
    hardlinks_close_right_after_deletion_test_base(Config, NodeP1, NodeP1, EmptyP2CheckSelectors),

    ct:print("Write on remote node test"),
    hardlinks_basic_test_base(Config, NodeP2, NodeP1, EmptyP1CheckSelectors),
    hardlinks_advanced_test_base(Config, NodeP2, NodeP1, EmptyP1CheckSelectors, EmptyP2CheckSelectors),
    hardlinks_open_close_test_base(Config, NodeP2, NodeP1, EmptyP1CheckSelectors),
    hardlinks_close_right_after_deletion_test_base(Config, NodeP2, NodeP1, EmptyP1CheckSelectors),

    % no need to duplicate this test as it is symmetrical
    hardlinks_chain_test_base(Config, NodeP1, NodeP2, EmptyP2CheckSelectors).


multiprovider_hardlinks_concurrent_references_test(Config) ->
    % Each provider registers its hardlink before it sees the other's, so the references
    % of the file are merged from two concurrent versions of its file_meta.
    P1Nodes = [NodeP1 | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    P2Nodes = [NodeP2 | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    CheckSelectors = ?EMPTY_P2_CHECK_SELECTORS,
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SessIdP1 = lfm_test_utils:get_user1_session_id(Config, NodeP1),
    SessIdP2 = lfm_test_utils:get_user1_session_id(Config, NodeP2),
    P1Id = rpc:call(NodeP1, oneprovider, get_id, []),
    P2Id = rpc:call(NodeP2, oneprovider, get_id, []),

    #{dir_guid := Dir1Guid, file_guid := FileGuid, file_uuid := FileUuid, file_size := FileSize} =
        create_file_seen_by_both_providers(Config, NodeP1),

    ok = dbsync_test_utils:hold_space_docs(P1Nodes, SpaceId, p1_docs),
    ok = dbsync_test_utils:hold_space_docs(P2Nodes, SpaceId, p2_docs),
    #{parent_guid := DirAGuid, hardlink_guids := [LinkAGuid]} = create_hardlinks_to_files(Config, NodeP1, [FileGuid]),
    #{parent_guid := DirBGuid, hardlink_guids := [LinkBGuid]} = create_hardlinks_to_files(Config, NodeP2, [FileGuid]),
    P1HeldDocs = dbsync_test_utils:collect_until_all_held_and_release(
        P1Nodes, p1_docs, [file_meta_doc_with_references_of(FileUuid, P2Id)], timer:seconds(2)),
    P2HeldDocs = dbsync_test_utils:collect_until_all_held_and_release(
        P2Nodes, p2_docs, [file_meta_doc_with_references_of(FileUuid, P1Id)], timer:seconds(2)),
    dbsync_test_utils:replay_docs(P1Nodes, P1HeldDocs),
    dbsync_test_utils:replay_docs(P2Nodes, P2HeldDocs),

    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, DirAGuid, DirBGuid], [{1, 1}, {0, 1}, {0, 1}], FileSize),

    % references are ordered by provider id, so after the file is deleted
    % the hardlink of the provider with the lower id becomes the main one
    LinkA = #{guid => LinkAGuid, dir => DirAGuid, creator => NodeP1, creator_session => SessIdP1},
    LinkB = #{guid => LinkBGuid, dir => DirBGuid, creator => NodeP2, creator_session => SessIdP2},
    {MainLink, OtherLink} = case P1Id < P2Id of
        true -> {LinkA, LinkB};
        false -> {LinkB, LinkA}
    end,
    #{guid := MainLinkGuid, dir := MainDirGuid, creator := MainLinkCreator, creator_session := MainLinkSessId} = MainLink,
    #{guid := OtherLinkGuid, dir := OtherDirGuid, creator := OtherLinkCreator, creator_session := OtherLinkSessId} = OtherLink,
    Dirs = [Dir1Guid, MainDirGuid, OtherDirGuid],

    ?assertEqual(ok, lfm_proxy:unlink(NodeP1, SessIdP1, ?FILE_REF(FileGuid))),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {1, 1}, {0, 1}], FileSize),

    ?assertEqual(ok, lfm_proxy:unlink(MainLinkCreator, MainLinkSessId, ?FILE_REF(MainLinkGuid))),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {0, 0}, {1, 1}], FileSize),

    ?assertEqual(ok, lfm_proxy:unlink(OtherLinkCreator, OtherLinkSessId, ?FILE_REF(OtherLinkGuid))),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {0, 0}, {0, 0}], FileSize),

    unlink_dirs(NodeP1, SessIdP1, Dirs).


multiprovider_hardlinks_remote_deletion_race_test(Config) ->
    % Checks that the delete of the file's location reads the pending reference changes when the
    % main hardlink is not the file itself. Otherwise P1 keeps LOGICAL_SIZE = FileSize in Dir3.
    P1Nodes = [NodeP1 | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    [NodeP2 | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    CheckSelectors = ?EMPTY_P2_CHECK_SELECTORS,
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SessIdP1 = lfm_test_utils:get_user1_session_id(Config, NodeP1),
    SessIdP2 = lfm_test_utils:get_user1_session_id(Config, NodeP2),
    P2Id = rpc:call(NodeP2, oneprovider, get_id, []),

    #{dir_guid := Dir1Guid, file_guid := FileGuid, file_uuid := FileUuid, file_size := FileSize} =
        create_file_seen_by_both_providers(Config, NodeP1),

    #{parent_guid := Dir2Guid, hardlink_guids := [LinkBGuid]} = create_hardlinks_to_files(Config, NodeP2, [FileGuid]),
    #{parent_guid := Dir3Guid, hardlink_guids := [LinkCGuid]} = create_hardlinks_to_files(Config, NodeP2, [FileGuid]),
    Dirs = [Dir1Guid, Dir2Guid, Dir3Guid],
    verify_hardlinks(Config, CheckSelectors, Dirs, [{1, 1}, {0, 1}, {0, 1}], FileSize),

    % the main hardlink becomes LinkB, the oldest reference
    ?assertEqual(ok, lfm_proxy:unlink(NodeP1, SessIdP1, ?FILE_REF(FileGuid))),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {1, 1}, {0, 1}], FileSize),

    ok = dbsync_test_utils:hold_space_docs(P1Nodes, SpaceId, p1_docs),
    hold_reference_list_handlers(P1Nodes),
    ?assertEqual(ok, lfm_proxy:unlink(NodeP2, SessIdP2, ?FILE_REF(LinkBGuid))),
    ?assertEqual(ok, lfm_proxy:unlink(NodeP2, SessIdP2, ?FILE_REF(LinkCGuid))),
    HeldDocs = dbsync_test_utils:collect_until_all_held_and_release(P1Nodes, p1_docs, [
        file_meta_doc_without_references_of(FileUuid, P2Id),
        deleted_file_meta_doc_of(file_id:guid_to_uuid(LinkBGuid)),
        deleted_file_meta_doc_of(file_id:guid_to_uuid(LinkCGuid))
    ], timer:seconds(2)),
    {FileDocs, OtherDocs} = lists:partition(fun(#document{key = Key}) -> Key =:= FileUuid end, HeldDocs),

    dbsync_test_utils:replay_docs(P1Nodes, FileDocs),
    ?assertEqual({ok, []}, rpc:call(NodeP1, file_meta_hardlinks, list_references, [FileUuid]), ?ATTEMPTS),

    % by now the file's local documents are removed on P1 while the reference list handler is still held
    dbsync_test_utils:replay_docs(P1Nodes, OtherDocs),
    LocationId = rpc:call(NodeP1, file_location, local_id, [FileUuid]),
    ?assertEqual({error, not_found}, rpc:call(NodeP1, file_location, get, [LocationId]), ?ATTEMPTS),

    release_reference_list_handlers(P1Nodes),

    % the live stats are checked first, as the reinitialization in verify_hardlinks would hide a leak
    verify_hardlinks_stats_enabled(Config, CheckSelectors, Dirs, [{0, 0}, {0, 0}, {0, 0}], FileSize),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {0, 0}, {0, 0}], FileSize),

    unlink_dirs(NodeP1, SessIdP1, Dirs).


multiprovider_hardlinks_stale_main_reinit_race_test(Config) ->
    % A reinit repairs a main hardlink left pointing at the deleted file. The links in DirA and DirB are
    % initialized in parallel, each by the collector of its own dir. The fix-ups are held so that both
    % initializations see the stale main before either repairs it. The file must still be counted once,
    % under the head of the references (LinkA).
    P1Nodes = [NodeP1 | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    CheckSelectors = ?EMPTY_P2_CHECK_SELECTORS,
    #{
        dirs := [_, DirAGuid, DirBGuid] = Dirs, file_uuid := FileUuid, file_size := FileSize,
        link_a_guid := LinkAGuid, link_b_guid := LinkBGuid
    } = create_two_links_to_deleted_file(Config, NodeP1),
    set_main_hardlink_to_deleted_file(NodeP1, FileUuid),

    hold_main_hardlink_fixups(P1Nodes, [file_id:guid_to_uuid(LinkAGuid), file_id:guid_to_uuid(LinkBGuid)]),
    disable(Config),
    enable(Config),
    % initialize_collections/1 returns only after the dir's first batch of children, i.e. after the
    % held fix-up, so it is called from spawned processes
    TestPid = self(),
    lists:foreach(fun(DirGuid) ->
        spawn(fun() ->
            Result = catch ?assertEqual(ok,
                rpc:call(NodeP1, dir_stats_collector, initialize_collections, [DirGuid]), ?ATTEMPTS),
            TestPid ! {collections_initialized, DirGuid, Result}
        end)
    end, [DirAGuid, DirBGuid]),
    % both initializations saw the stale main before either repaired it
    ?assertEqual(2, release_main_hardlink_fixups(P1Nodes)),
    lists:foreach(fun(DirGuid) ->
        receive {collections_initialized, D, Result} when D =:= DirGuid -> ?assertEqual(ok, Result)
        after timer:seconds(60) -> ct:fail("Initialization of collections of ~tp did not finish", [DirGuid])
        end
    end, [DirAGuid, DirBGuid]),

    verify_hardlinks_stats_enabled(Config, CheckSelectors, Dirs, [{0, 0}, {1, 1}, {0, 1}], FileSize),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {1, 1}, {0, 1}], FileSize),

    delete_links_and_dirs(Config, NodeP1, [LinkAGuid, LinkBGuid], Dirs, FileSize).


multiprovider_hardlinks_lost_reference_changes_test(Config) ->
    % A reference added by the other provider is accounted by the handler that
    % handle_references_list_changes/3 spawns, while the change itself is kept only in node_cache.
    % A provider restart in between (simulated by killing the held handler and clearing its node_cache
    % entry) must not lose the change. Fails until the handling is persistent (@TODO VFS-12199).
    P1Nodes = [NodeP1 | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    [NodeP2 | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    CheckSelectors = ?EMPTY_P2_CHECK_SELECTORS,
    SessIdP1 = lfm_test_utils:get_user1_session_id(Config, NodeP1),
    SessIdP2 = lfm_test_utils:get_user1_session_id(Config, NodeP2),
    #{dir_guid := Dir1Guid, file_guid := FileGuid, file_uuid := FileUuid, file_size := FileSize} =
        create_file_seen_by_both_providers(Config, NodeP1),

    hold_reference_list_handlers(P1Nodes),
    #{parent_guid := Dir2Guid, hardlink_guids := [LinkBGuid]} = create_hardlinks_to_files(Config, NodeP2, [FileGuid]),
    drop_reference_list_handlers(P1Nodes, FileUuid),
    Dirs = [Dir1Guid, Dir2Guid],

    % the live stats are checked first, as the reinitialization in verify_hardlinks recalculates them
    verify_hardlinks_stats_enabled(Config, CheckSelectors, Dirs, [{1, 1}, {0, 1}], FileSize),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{1, 1}, {0, 1}], FileSize),

    ?assertEqual(ok, lfm_proxy:unlink(NodeP2, SessIdP2, ?FILE_REF(LinkBGuid))),
    ?assertEqual(ok, lfm_proxy:unlink(NodeP1, SessIdP1, ?FILE_REF(FileGuid))),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {0, 0}], FileSize),
    unlink_dirs(NodeP1, SessIdP1, Dirs).


multiprovider_remote_deletion_of_opened_file_test(Config) ->
    % P2 first sees the file when it is already deleted (still opened on P1) and gets P1's location only
    % after that - as when dbsync sends only the last versions of the docs changed within one broadcast
    % interval. P2 has no local location to delete then, and must not create one afterwards: it would
    % keep the file's size in the stats of its former parent.
    [NodeP1 | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    P2Nodes = [NodeP2 | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SessIdP1 = lfm_test_utils:get_user1_session_id(Config, NodeP1),
    P1Id = rpc:call(NodeP1, oneprovider, get_id, []),

    ok = dbsync_test_utils:hold_space_docs(P2Nodes, SpaceId, p2_docs),
    #{parent_guid := DirGuid, file_guids := [FileGuid], file_size := FileSize} =
        create_regular_files(Config, NodeP1, 1),
    FileUuid = file_id:guid_to_uuid(FileGuid),
    {ok, Handle} = ?assertMatch({ok, _}, lfm_proxy:open(NodeP1, SessIdP1, ?FILE_REF(FileGuid), read)),
    ?assertEqual(ok, lfm_proxy:unlink(NodeP1, SessIdP1, ?FILE_REF(FileGuid))),

    IsDeletedFileMetaDoc = deleted_file_meta_doc_of(FileUuid),
    IsLocationDoc = file_location_doc_of(FileUuid, P1Id, FileSize),
    HeldDocs = dbsync_test_utils:collect_until_all_held_and_release(
        P2Nodes, p2_docs, [IsDeletedFileMetaDoc, IsLocationDoc], timer:seconds(2)),
    {FileDocs, OtherDocs} = lists:partition(is_doc_of_file(FileUuid), HeldDocs),
    % every earlier version of the file's docs is dropped, so P2 never sees the file alive
    DeletedFileMetaDoc = lists:last(lists:filter(IsDeletedFileMetaDoc, FileDocs)),
    LocationDoc = lists:last(lists:filter(IsLocationDoc, FileDocs)),
    dbsync_test_utils:replay_docs(P2Nodes, OtherDocs),
    dbsync_test_utils:replay_docs(P2Nodes, [DeletedFileMetaDoc, LocationDoc]),

    % the location's hook runs within the replay, so its effect is already there
    ?assertEqual({error, not_found}, rpc:call(NodeP2, file_location, get_local, [FileUuid])),
    % live stats first, as the reinitialization in verify_after_delete_of_opened_file would hide a leak
    verify_hardlinks_stats_enabled(Config, ?EMPTY_P2_CHECK_SELECTORS, [DirGuid], [{0, 0}], FileSize),
    verify_opened_deleted_files_stats_enabled(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, 1, FileSize),
    verify_opened_deleted_files_stats_enabled(
        Config, {empty_provider, ?PROVIDER_DELETING_FILES_NODES_SELECTOR}, 0, FileSize),

    ?assertEqual(ok, lfm_proxy:close(NodeP1, Handle)),
    verify_after_delete_of_opened_file(Config, ?EMPTY_P2_CHECK_SELECTORS, [DirGuid], [{0, 0}], 0, FileSize),
    unlink_dirs(NodeP1, SessIdP1, [DirGuid]).


multiprovider_hardlinks_deletion_concurrent_with_deregistration_test(Config) ->
    % P2 deletes the file and then the hardlink, which P1 created - so P1 deregisters it. P1 applies the
    % deletion of the hardlink before the deletion of the file (the docs of one dbsync batch are applied in
    % parallel), so its version of the file's file_meta is concurrent with P2's deleted one. The mode change
    % on P1 makes P1's version win by revision; the file must stay deleted on both providers anyway.
    % Otherwise the file's documents are never removed and its size stays in the stats of its parent.
    P1Nodes = [NodeP1 | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    [NodeP2 | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    CheckSelectors = ?EMPTY_P2_CHECK_SELECTORS,
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SessIdP1 = lfm_test_utils:get_user1_session_id(Config, NodeP1),
    SessIdP2 = lfm_test_utils:get_user1_session_id(Config, NodeP2),

    #{dir_guid := Dir1Guid, file_guid := FileGuid, file_uuid := FileUuid, file_size := FileSize} =
        create_file_seen_by_both_providers(Config, NodeP1),
    #{parent_guid := Dir2Guid, hardlink_guids := [LinkGuid]} = create_hardlinks_to_files(Config, NodeP1, [FileGuid]),
    Dirs = [Dir1Guid, Dir2Guid],
    verify_hardlinks(Config, CheckSelectors, Dirs, [{1, 1}, {0, 1}], FileSize),

    ok = dbsync_test_utils:hold_space_docs(P1Nodes, SpaceId, p1_docs),
    ?assertEqual(ok, lfm_proxy:unlink(NodeP2, SessIdP2, ?FILE_REF(FileGuid))),
    ?assertEqual(ok, lfm_proxy:unlink(NodeP2, SessIdP2, ?FILE_REF(LinkGuid))),
    IsDeletedFileMetaDoc = deleted_file_meta_doc_of(FileUuid),
    HeldDocs = dbsync_test_utils:collect_until_all_held_and_release(P1Nodes, p1_docs, [
        IsDeletedFileMetaDoc,
        deleted_file_meta_doc_of(file_id:guid_to_uuid(LinkGuid))
    ], timer:seconds(2)),
    {FileDocs, OtherDocs} = lists:partition(is_doc_of_file(FileUuid), HeldDocs),

    dbsync_test_utils:replay_docs(P1Nodes, OtherDocs),
    % P1 has deregistered the hardlink while the file is not deleted there yet
    ?assertEqual({ok, [FileUuid]}, rpc:call(NodeP1, file_meta_hardlinks, list_references, [FileUuid]), ?ATTEMPTS),
    ?assertEqual(ok, lfm_proxy:set_perms(NodeP1, SessIdP1, ?FILE_REF(FileGuid), 8#600)),
    #document{revs = [DeletingRev | _]} = lists:last(lists:filter(IsDeletedFileMetaDoc, FileDocs)),
    {ok, #document{revs = [ConcurrentRev | _]}} = ?assertMatch({ok, _},
        rpc:call(NodeP1, file_meta, get_including_deleted, [FileUuid])),
    ?assertEqual(true, rpc:call(NodeP1, datastore_rev, is_greater, [ConcurrentRev, DeletingRev])),
    dbsync_test_utils:replay_docs(P1Nodes, FileDocs),

    lists:foreach(fun(Node) ->
        ?assertEqual(false, rpc:call(Node, file_meta, exists, [FileUuid]), ?ATTEMPTS),
        ?assertEqual({error, not_found}, rpc:call(Node, file_location, get_local, [FileUuid]), ?ATTEMPTS)
    end, [NodeP1, NodeP2]),
    % the live stats are checked first, as the reinitialization in verify_hardlinks recalculates them
    verify_hardlinks_stats_enabled(Config, CheckSelectors, Dirs, [{0, 0}, {0, 0}], FileSize),
    verify_hardlinks(Config, CheckSelectors, Dirs, [{0, 0}, {0, 0}], FileSize),
    unlink_dirs(NodeP1, SessIdP1, Dirs).


hardlinks_basic_test_base(Config, Creator, Worker, CheckSelectors) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    [OpenedFileCheckSelector | _] = CheckSelectors,

    #{
        parent_guid := Dir1Guid,
        file_guids := [File1Guid, File2Guid, File3Guid, File4Guid] = FileGuids,
        file_size := FileSize
    } = create_regular_files(Config, Creator, 4),

    #{parent_guid := Dir2Guid, hardlink_guids := [Link1Guid, Link2Guid, Link3Guid, Link4Guid]} =
        create_hardlinks_to_files(Config, Creator, FileGuids),

    DirGuids = [Dir1Guid, Dir2Guid],

    % * deletion of file hardlinks

    % list of tuples describe {INodesExpectedCount, LinksExpectedCount} for each dir
    verify_hardlinks(Config, CheckSelectors, DirGuids, [{4, 4}, {0, 4}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link1Guid))),
    verify_hardlinks(Config, CheckSelectors, DirGuids, [{4, 4}, {0, 3}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File1Guid))),
    verify_hardlinks(Config, CheckSelectors, DirGuids, [{3, 3}, {0, 3}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File2Guid))),
    verify_hardlinks(Config, CheckSelectors, DirGuids, [{2, 2}, {1, 3}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link2Guid))),
    verify_hardlinks(Config, CheckSelectors, DirGuids, [{2, 2}, {0, 2}], FileSize),

    % * deletion of an opened file, the main hardlink first
    {ok, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(Link3Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File3Guid))),
    verify_hardlinks(Config, CheckSelectors, DirGuids, [{1, 1}, {1, 2}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link3Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids, [{1, 1}, {0, 1}], 1, FileSize),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle1)),
    verify_after_delete_of_opened_file(Config, CheckSelectors, DirGuids, [{1, 1}, {0, 1}], 0, FileSize),

    % * deletion of an opened file, not the main hardlink first
    {ok, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(Link4Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link4Guid))),
    verify_hardlinks(Config, CheckSelectors, DirGuids, [{1, 1}, {0, 0}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File4Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids, [{0, 0}, {0, 0}], 1, FileSize),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle2)),
    verify_after_delete_of_opened_file(Config, CheckSelectors, DirGuids, [{0, 0}, {0, 0}], 0, FileSize),

    ?assertMatch(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Dir1Guid))),
    ?assertMatch(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Dir2Guid))).


hardlinks_advanced_test_base(Config, Creator, Worker, CheckSelectors, OverriddenFileCheckSelectors) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    [OverriddenOpenedFileCheckSelector | _] = OverriddenFileCheckSelectors,

    #{
        parent_guid := Dir3Guid,
        file_guids := [File5Guid, File6Guid, File7Guid] = FileGuids2,
        file_size := FileSize
    } = create_regular_files(Config, Creator, 3),

    #{parent_guid := Dir1Guid, hardlink_guids := [Link5Guid, Link6Guid, Link7Guid]} =
        create_hardlinks_to_files(Config, Creator, FileGuids2),

    #{parent_guid := Dir2Guid, hardlink_guids := [Link8Guid, Link9Guid, Link10Guid]} =
        create_hardlinks_to_files(Config, Creator, FileGuids2),

    DirGuids2 = [Dir1Guid, Dir2Guid, Dir3Guid],

    % * deletion of file hardlinks with content modification
    verify_hardlinks(Config, CheckSelectors, DirGuids2, [{0, 3}, {0, 3}, {3, 3}], FileSize),
    append_files(Config, Worker, [File5Guid, Link6Guid, Link10Guid], 0), % Override on writer node
    FileSize2 = append_files(Config, Worker, [File5Guid, Link6Guid, Link10Guid], FileSize),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{0, 3}, {0, 3}, {3, 3}], FileSize2),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File5Guid))),
    FileSize3 = append_files(Config, Worker, [Link5Guid, File6Guid, Link10Guid], FileSize2),
    % the inode of the deleted File5 is accounted to the first of its remaining references,
    % which is Link5 in Dir1 - the hardlinks of Dir1 were registered before those of Dir2
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{1, 3}, {0, 3}, {2, 2}], FileSize3),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link8Guid))),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{1, 3}, {0, 2}, {2, 2}], FileSize3),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link5Guid))),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{0, 2}, {0, 2}, {2, 2}], FileSize3),

    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link9Guid))),
    FileSize4 = append_files(Config, Worker, [Link6Guid, File7Guid], FileSize3),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{0, 2}, {0, 1}, {2, 2}], FileSize4),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File6Guid))),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{1, 2}, {0, 1}, {1, 1}], FileSize4),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link6Guid))),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{0, 1}, {0, 1}, {1, 1}], FileSize4),

    % * appending to an opened deleted file
    {ok, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(File7Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File7Guid))),
    % as with File5 above, the inode of the deleted File7 is accounted to the first of its
    % remaining references, which is Link7 in Dir1
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{1, 1}, {0, 1}, {0, 0}], FileSize4),
    FileSize5 = append_files(Config, Worker, [Link7Guid], FileSize4),
    ?assertMatch({ok, _}, lfm_proxy:write(Worker, Handle3, FileSize5, <<"xyz">>)),
    FileSize6 = FileSize5 + 3,
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link7Guid))),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids2, [{0, 0}, {1, 1}, {0, 0}], FileSize6),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link10Guid))),
    ?assertMatch({ok, _}, lfm_proxy:write(Worker, Handle3, FileSize6, <<"xyz">>)),
    FileSize7 = FileSize6 + 3,
    verify_after_delete_of_opened_file(Config, OverriddenOpenedFileCheckSelector, DirGuids2,
        [{0, 0}, {0, 0}, {0, 0}], 1, FileSize7),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle3)),
    verify_after_delete_of_opened_file(Config, OverriddenFileCheckSelectors, DirGuids2, [{0, 0}, {0, 0}, {0, 0}], 0, FileSize7),

    % * rename on hardlinks
    #{parent_guid := Dir4Guid, file_guids := [File8Guid]} = create_regular_files(Config, Creator, 1),
    DirGuids3 = DirGuids2 ++ [Dir4Guid],
    Link11Guid = create_hardlink_in_dir(Config, Creator, Dir3Guid, File8Guid),

    verify_hardlinks(Config, CheckSelectors, DirGuids3, [{0, 0}, {0, 0}, {0, 1}, {1, 1}], FileSize),
    ?assertMatch({ok, _}, lfm_proxy:mv(Worker, SessId, ?FILE_REF(Link11Guid), ?FILE_REF(Dir1Guid), generator:gen_name())),
    verify_hardlinks(Config, CheckSelectors, DirGuids3, [{0, 1}, {0, 0}, {0, 0}, {1, 1}], FileSize),
    append_files(Config, Worker, [Link11Guid], 0), % Override on writer node
    FileSize8 = append_files(Config, Worker, [Link11Guid], FileSize),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids3, [{0, 1}, {0, 0}, {0, 0}, {1, 1}], FileSize8),
    ?assertMatch({ok, _}, lfm_proxy:mv(Worker, SessId, ?FILE_REF(File8Guid), ?FILE_REF(Dir2Guid), generator:gen_name())),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids3, [{0, 1}, {1, 1}, {0, 0}, {0, 0}], FileSize8),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File8Guid))),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids3, [{1, 1}, {0, 0}, {0, 0}, {0, 0}], FileSize8),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link11Guid))),
    verify_hardlinks(Config, OverriddenFileCheckSelectors, DirGuids3, [{0, 0}, {0, 0}, {0, 0}, {0, 0}], FileSize8),

    % * rename of a dir with hardlinks
    {File9Guid, _} = create_reg_file_in_dir(Config, Creator, Dir1Guid),
    {File10Guid, _} = create_reg_file_in_dir(Config, Creator, Dir2Guid),
    create_hardlink_in_dir(Config, Creator, Dir1Guid, File10Guid),
    create_hardlink_in_dir(Config, Creator, Dir3Guid, File9Guid),

    % Note - list of tuples describe {INodesExpectedCount, LinksExpectedCount} or
    %        {INodesExpectedCount, LinksExpectedCount, DirExpectedCount} if dir contains subdirectories
    verify_hardlinks(Config, CheckSelectors, DirGuids3, [{1, 2}, {1, 1}, {0, 1}, {0, 0}], FileSize),
    ?assertMatch({ok, _}, lfm_proxy:mv(Worker, SessId, ?FILE_REF(Dir2Guid), ?FILE_REF(Dir4Guid), generator:gen_name())),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir3Guid, Dir4Guid], [{1, 2}, {0, 1}, {1, 1, 1}], FileSize),
    ?assertMatch({ok, _}, lfm_proxy:mv(Worker, SessId, ?FILE_REF(Dir3Guid), ?FILE_REF(Dir4Guid), generator:gen_name())),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir4Guid], [{1, 2}, {1, 2, 2}], FileSize),
    ?assertMatch({ok, _}, lfm_proxy:mv(Worker, SessId, ?FILE_REF(Dir1Guid), ?FILE_REF(Dir4Guid), generator:gen_name())),
    verify_hardlinks(Config, CheckSelectors, [Dir4Guid], [{2, 4, 3}], FileSize),

    % * recursive deletion of dirs with hardlinks
    ?assertMatch(ok, lfm_proxy:rm_recursive(Worker, SessId, ?FILE_REF(Dir2Guid))),
    verify_hardlinks(Config, CheckSelectors, [Dir4Guid], [{2, 3, 2}], FileSize),
    ?assertMatch(ok, lfm_proxy:rm_recursive(Worker, SessId, ?FILE_REF(Dir3Guid))),
    verify_hardlinks(Config, CheckSelectors, [Dir4Guid], [{2, 2, 1}], FileSize),
    ?assertMatch(ok, lfm_proxy:rm_recursive(Worker, SessId, ?FILE_REF(Dir1Guid))),
    verify_hardlinks(Config, CheckSelectors, [Dir4Guid], [{0, 0}], FileSize),
    ?assertMatch(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Dir4Guid))).


hardlinks_open_close_test_base(Config, Creator, Worker, CheckSelectors) ->
    % * verify multiple open/close operations on a single file/hardlink and cleaning of files after provider restart

    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    [OpenedFileCheckSelector | _] = CheckSelectors,

    #{
        parent_guid := Dir5Guid,
        file_guids := [File12Guid, File13Guid, File14Guid, File15Guid] = FileGuids3,
        file_size := FileSize
    } = create_regular_files(Config, Creator, 4),

    #{parent_guid := Dir6Guid, hardlink_guids := [Link12Guid, Link13Guid, Link14Guid, Link15Guid]} =
        create_hardlinks_to_files(Config, Creator, FileGuids3),

    DirGuids4 = [Dir5Guid, Dir6Guid],

    verify_hardlinks(Config, CheckSelectors, DirGuids4, [{4, 4}, {0, 4}], FileSize),
    {ok, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(Link12Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File12Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{3, 3}, {1, 4}], 0, FileSize),
    {ok, Handle5} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(Link12Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link12Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{3, 3}, {0, 3}], 1, FileSize),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle4)),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle5)),
    verify_after_delete_of_opened_file(Config, CheckSelectors, DirGuids4, [{3, 3}, {0, 3}], 0, FileSize),

    {ok, Handle6} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(File13Guid), rdwr)),
    {ok, Handle7} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(Link13Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File13Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{2, 2}, {1, 3}], 0, FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link13Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{2, 2}, {0, 2}], 1, FileSize),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle6)),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle7)),
    verify_after_delete_of_opened_file(Config, CheckSelectors, DirGuids4, [{2, 2}, {0, 2}], 0, FileSize),

    {ok, Handle8} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(File14Guid), rdwr)),
    {ok, Handle9} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(Link14Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File14Guid))),
    verify_after_delete_of_opened_file(Config, CheckSelectors, DirGuids4, [{1, 1}, {1, 2}], 0, FileSize),

    {ok, Handle10} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(File15Guid), rdwr)),
    {ok, Handle11} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(Link15Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File15Guid))),
    verify_after_delete_of_opened_file(Config, CheckSelectors, DirGuids4, [{0, 0}, {2, 2}], 0, FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link15Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{0, 0}, {1, 1}], 1, FileSize),

    ?assertMatch(ok, rpc:call(Worker, fslogic_delete, cleanup_opened_files, [])),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{0, 0}, {1, 1}], 0, FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link14Guid))),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{0, 0}, {0, 0}], 0, FileSize),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle8)),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle9)),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle10)),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle11)),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{0, 0}, {0, 0}], 0, FileSize),

    ?assertMatch(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Dir5Guid))),
    ?assertMatch(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Dir6Guid))).


hardlinks_close_right_after_deletion_test_base(Config, Creator, Worker, CheckSelectors) ->
    % * test file close right after last hardlink deletion

    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    [OpenedFileCheckSelector | _] = CheckSelectors,

    #{
        parent_guid := Dir6Guid,
        file_guids := [File16Guid] = FileGuids3,
        file_size := FileSize
    } = create_regular_files(Config, Creator, 1),

    #{parent_guid := Dir5Guid, hardlink_guids := [Link16Guid]} =
        create_hardlinks_to_files(Config, Creator, FileGuids3),

    DirGuids4 = [Dir5Guid, Dir6Guid],

    verify_hardlinks(Config, CheckSelectors, DirGuids4, [{0, 1}, {1, 1}], FileSize),

    {ok, Handle12} = ?assertMatch({ok, _}, lfm_proxy:open(Worker, SessId, ?FILE_REF(File16Guid), rdwr)),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(File16Guid))),
    ?assertEqual(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Link16Guid))),
    ?assertEqual(ok, lfm_proxy:close(Worker, Handle12)),
    % the deletion ends asynchronously (when the hardlink was created by the other provider, it is
    % deregistered there and the file is removed only after that change comes back), so the stats
    % are checked once no step that could still change them is left
    await_file_deletion_finished(Config, CheckSelectors, File16Guid),
    verify_after_delete_of_opened_file(Config, OpenedFileCheckSelector, DirGuids4, [{0, 0}, {0, 0}], 0, FileSize),

    ?assertMatch(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Dir5Guid))),
    ?assertMatch(ok, lfm_proxy:unlink(Worker, SessId, ?FILE_REF(Dir6Guid))).


hardlinks_chain_test_base(Config, WorkerA, WorkerB, CheckSelectors) ->
    % * test hardlinks created from another hardlink when referenced file is deleted
    % * test main hardlink selection with coexisting hardlinks created on different provider

    SessIdFun = fun(Worker) -> lfm_test_utils:get_user1_session_id(Config, Worker) end,

    #{parent_guid := Dir1Guid, file_guids := [File1Guid], file_size := FileSize} =
        create_regular_files(Config, WorkerA, 1),

    #{parent_guid := Dir2Guid, hardlink_guids := [LinkAGuid]} =
        create_hardlinks_to_files(Config, WorkerA, [File1Guid]),

    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir2Guid], [{1, 1}, {0, 1}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(WorkerA, SessIdFun(WorkerA), ?FILE_REF(File1Guid))),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir2Guid], [{0, 0}, {1, 1}], FileSize),

    #{parent_guid := Dir3Guid, hardlink_guids := [LinkBGuid]} =
        create_hardlinks_to_files(Config, WorkerB, [LinkAGuid]),

    % registering LinkB has just updated the file_meta of the deleted File1; unlinking File1 again, on
    % either provider, reruns the local deletion and must change neither the result nor the stats
    lists:foreach(fun(Worker) ->
        ?assertEqual(ok, lfm_proxy:unlink(Worker, SessIdFun(Worker), ?FILE_REF(File1Guid)))
    end, lists:usort([WorkerA, WorkerB])),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir2Guid, Dir3Guid], [{0, 0}, {1, 1}, {0, 1}], FileSize),
    ?assertEqual(ok, lfm_proxy:unlink(WorkerA, SessIdFun(WorkerA), ?FILE_REF(LinkAGuid))),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir2Guid, Dir3Guid], [{0, 0}, {0, 0}, {1, 1}], FileSize),

    #{parent_guid := Dir4Guid, hardlink_guids := [LinkCGuid]} =
        create_hardlinks_to_files(Config, WorkerA, [LinkBGuid]),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir2Guid, Dir3Guid, Dir4Guid], [{0, 0}, {0, 0}, {1, 1}, {0, 1}], FileSize),

    ?assertEqual(ok, lfm_proxy:unlink(WorkerB, SessIdFun(WorkerB), ?FILE_REF(LinkBGuid))),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir2Guid, Dir3Guid, Dir4Guid], [{0, 0}, {0, 0}, {0, 0}, {1, 1}], FileSize),

    ?assertEqual(ok, lfm_proxy:unlink(WorkerB, SessIdFun(WorkerB), ?FILE_REF(LinkCGuid))),
    verify_hardlinks(Config, CheckSelectors, [Dir1Guid, Dir2Guid, Dir3Guid, Dir4Guid], [{0, 0}, {0, 0}, {0, 0}, {0, 0}], FileSize),

    ?assertMatch(ok, lfm_proxy:unlink(WorkerA, SessIdFun(WorkerA), ?FILE_REF(Dir1Guid))),
    ?assertMatch(ok, lfm_proxy:unlink(WorkerA, SessIdFun(WorkerA), ?FILE_REF(Dir2Guid))),
    ?assertMatch(ok, lfm_proxy:unlink(WorkerA, SessIdFun(WorkerA), ?FILE_REF(Dir3Guid))),
    ?assertMatch(ok, lfm_proxy:unlink(WorkerA, SessIdFun(WorkerA), ?FILE_REF(Dir4Guid))).


% Creates a regular file in a new dir on Node and waits until both providers count it in dir stats
create_file_seen_by_both_providers(Config, Node) ->
    #{parent_guid := DirGuid, file_guids := [FileGuid], file_size := FileSize} = create_regular_files(Config, Node, 1),
    verify_hardlinks(Config, ?EMPTY_P2_CHECK_SELECTORS, [DirGuid], [{1, 1}], FileSize),
    #{dir_guid => DirGuid, file_guid => FileGuid, file_uuid => file_id:guid_to_uuid(FileGuid), file_size => FileSize}.


% Waits until, on every node of NodesSelectors, the local location of the file is removed (the last step
% of its deletion) and no reference list change of the file is pending (see handle_references_list_changes/3).
await_file_deletion_finished(Config, NodesSelectors, FileGuid) ->
    FileUuid = file_id:guid_to_uuid(FileGuid),
    Nodes = lists:flatmap(fun(Selector) -> ?config(get_config_nodes_selector(Selector), Config) end, NodesSelectors),
    lists:foreach(fun(Node) ->
        ?assertEqual({error, not_found}, rpc:call(Node, file_location, get_local, [FileUuid]), ?ATTEMPTS),
        ?assertEqual(undefined, rpc:call(Node, node_cache, get, [{dir_size_stats, FileUuid}, undefined]), ?ATTEMPTS)
    end, lists:usort(Nodes)).


unlink_dirs(Node, SessId, DirGuids) ->
    lists:foreach(fun(DirGuid) ->
        ?assertMatch(ok, lfm_proxy:unlink(Node, SessId, ?FILE_REF(DirGuid)))
    end, DirGuids).


% Runs inside a mock expectation, on the worker: reports {call_held, Tag, self()} to TestPid, waits for
% release_held_call, runs CallFun and reports {call_finished, Tag, self()}.
run_when_released(TestPid, Tag, CallFun) ->
    TestPid ! {call_held, Tag, self()},
    receive release_held_call -> ok end,
    Result = CallFun(),
    TestPid ! {call_finished, Tag, self()},
    Result.


% Awaits the first call held with Tag, then collects the ones held until none arrives for 2 s.
await_held_calls(Tag) ->
    receive
        {call_held, T, Pid} when T =:= Tag -> [Pid | collect_held_calls(Tag, timer:seconds(2))]
    after timer:seconds(60) ->
        ct:fail("No call held for ~tp", [Tag])
    end.


% Collects the calls held with Tag until none arrives for DrainMs; may return [].
collect_held_calls(Tag, DrainMs) ->
    receive
        {call_held, T, Pid} when T =:= Tag -> [Pid | collect_held_calls(Tag, DrainMs)]
    after DrainMs ->
        []
    end.


% Releases HeldPids and awaits their end before unloading the mock of Module.
release_held_calls(Nodes, Module, Tag, HeldPids) ->
    lists:foreach(fun(Pid) -> Pid ! release_held_call end, HeldPids),
    lists:foreach(fun(Pid) ->
        receive {call_finished, T, FinishedPid} when T =:= Tag, FinishedPid =:= Pid -> ok
        after timer:seconds(60) -> ct:fail("Held call ~tp (~tp) did not finish", [Pid, Tag])
        end
    end, HeldPids),
    test_utils:mock_unload(Nodes, Module).


% Holds, on Nodes, the handler that handle_references_list_changes/3 spawns: it stops after
% node_cache already records the change and before the handler enters the replica synchronizer
% (see run_when_released/3, tag reference_list_handler).
hold_reference_list_handlers(Nodes) ->
    TestPid = self(),
    ok = test_utils:mock_new(Nodes, replica_synchronizer, [passthrough]),
    ok = test_utils:mock_expect(Nodes, replica_synchronizer, apply, fun(FileCtx, Fun) ->
        case is_reference_list_changes_handler(Fun) of
            true ->
                run_when_released(TestPid, reference_list_handler, fun() -> meck:passthrough([FileCtx, Fun]) end);
            false ->
                meck:passthrough([FileCtx, Fun])
        end
    end).


is_reference_list_changes_handler(Fun) when is_function(Fun) ->
    {module, Module} = erlang:fun_info(Fun, module),
    {name, Name} = erlang:fun_info(Fun, name),
    Module =:= dir_size_stats andalso
        lists:prefix("-handle_references_list_changes/3-fun-", atom_to_list(Name));
is_reference_list_changes_handler(_) ->
    false.


% Releases the handlers held until now (they are all spawned before the file's location is
% deleted, so a short drain collects them), awaits their end and unloads the mock.
release_reference_list_handlers(Nodes) ->
    HandlerPids = await_held_calls(reference_list_handler),
    release_held_calls(Nodes, replica_synchronizer, reference_list_handler, HandlerPids).


% Simulates a restart of the provider while the held reference list handlers are pending: the
% handlers die and the changes node_cache keeps for FileUuid (the referenced uuid) are lost.
drop_reference_list_handlers(Nodes, FileUuid) ->
    HandlerPids = await_held_calls(reference_list_handler),
    lists:foreach(fun(Pid) -> exit(Pid, kill) end, HandlerPids),
    lists:foreach(fun(Node) ->
        ?assertEqual(ok, rpc:call(Node, node_cache, clear, [{dir_size_stats, FileUuid}]))
    end, Nodes),
    test_utils:mock_unload(Nodes, replica_synchronizer).


% Holds, on Nodes, every fslogic_location:replace_main_hardlink/2 call that sets one of HardlinkUuids
% (see run_when_released/3, tag main_hardlink_fixup).
hold_main_hardlink_fixups(Nodes, HardlinkUuids) ->
    TestPid = self(),
    ok = test_utils:mock_new(Nodes, fslogic_location, [passthrough]),
    ok = test_utils:mock_expect(Nodes, fslogic_location, replace_main_hardlink,
        fun(ExpectedMainHardlinkUuid, NewMainHardlinkUuid) ->
            PassthroughFun = fun() -> meck:passthrough([ExpectedMainHardlinkUuid, NewMainHardlinkUuid]) end,
            case lists:member(NewMainHardlinkUuid, HardlinkUuids) of
                true -> run_when_released(TestPid, main_hardlink_fixup, PassthroughFun);
                false -> PassthroughFun()
            end
        end).


% Releases the fix-ups held until none arrives for 15 s and returns their number.
release_main_hardlink_fixups(Nodes) ->
    FixupPids = collect_held_calls(main_hardlink_fixup, timer:seconds(15)),
    release_held_calls(Nodes, fslogic_location, main_hardlink_fixup, FixupPids),
    length(FixupPids).


% Creates File in Dir1 and then LinkA (older) in DirA and LinkB in DirB, all on Node, and deletes File;
% LinkA, the head of the references, becomes the main hardlink.
create_two_links_to_deleted_file(Config, Node) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Node),
    #{dir_guid := Dir1Guid, file_guid := FileGuid, file_uuid := FileUuid, file_size := FileSize} =
        create_file_seen_by_both_providers(Config, Node),
    #{parent_guid := DirAGuid, hardlink_guids := [LinkAGuid]} = create_hardlinks_to_files(Config, Node, [FileGuid]),
    #{parent_guid := DirBGuid, hardlink_guids := [LinkBGuid]} = create_hardlinks_to_files(Config, Node, [FileGuid]),
    Dirs = [Dir1Guid, DirAGuid, DirBGuid],
    ?assertEqual(ok, lfm_proxy:unlink(Node, SessId, ?FILE_REF(FileGuid))),
    verify_hardlinks(Config, ?EMPTY_P2_CHECK_SELECTORS, Dirs, [{0, 0}, {1, 1}, {0, 1}], FileSize),
    #{
        dirs => Dirs,
        file_uuid => FileUuid,
        file_size => FileSize,
        link_a_guid => LinkAGuid,
        link_b_guid => LinkBGuid
    }.


% Puts the location of FileUuid on Node into the state an upgrade leaves behind for a file deleted
% before it (see file_location:upgrade_record/2): the main hardlink is the deleted file itself.
set_main_hardlink_to_deleted_file(Node, FileUuid) ->
    ?assertEqual(false, rpc:call(Node, file_meta, exists, [FileUuid])),
    ?assertMatch({ok, _}, rpc:call(Node, fslogic_location, set_main_hardlink, [FileUuid])),
    ?assertEqual({ok, FileUuid}, rpc:call(Node, fslogic_location, get_main_hardlink, [FileUuid])).


delete_links_and_dirs(Config, Node, LinkGuids, Dirs, FileSize) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Node),
    lists:foreach(fun(LinkGuid) ->
        ?assertEqual(ok, lfm_proxy:unlink(Node, SessId, ?FILE_REF(LinkGuid)))
    end, LinkGuids),
    verify_hardlinks(Config, ?EMPTY_P2_CHECK_SELECTORS, Dirs, [{0, 0} || _ <- Dirs], FileSize),
    unlink_dirs(Node, SessId, Dirs).


% dbsync matcher: the file_meta doc of FileUuid carrying a non-empty references list of ProviderId
file_meta_doc_with_references_of(FileUuid, ProviderId) ->
    file_meta_doc_with_provider_references_matching(FileUuid, ProviderId, fun(ProviderReferences) ->
        ProviderReferences =/= []
    end).


% dbsync matcher: the file_meta doc of FileUuid in which ProviderId has no references left
file_meta_doc_without_references_of(FileUuid, ProviderId) ->
    file_meta_doc_with_provider_references_matching(FileUuid, ProviderId, fun(ProviderReferences) ->
        ProviderReferences =:= []
    end).


file_meta_doc_with_provider_references_matching(FileUuid, ProviderId, ProviderReferencesPredicate) ->
    fun
        (#document{key = Key, value = #file_meta{references = References}})
            when Key =:= FileUuid, is_map(References) ->
            ProviderReferencesPredicate(maps:get(ProviderId, References, []));
        (_) ->
            false
    end.


% dbsync matcher: the deleted file_meta doc of Uuid
deleted_file_meta_doc_of(Uuid) ->
    fun
        (#document{key = Key, deleted = DocDeleted, value = #file_meta{deleted = Deleted}}) when Key =:= Uuid ->
            DocDeleted orelse Deleted;
        (_) ->
            false
    end.


% dbsync matcher: a not deleted file_location doc of the file, created by the given provider
file_location_doc_of(FileUuid, ProviderId, Size) ->
    fun
        (#document{deleted = false, value = #file_location{uuid = Uuid, provider_id = Provider, size = LocationSize}})
            when Uuid =:= FileUuid, Provider =:= ProviderId, LocationSize =:= Size ->
            true;
        (_) ->
            false
    end.


% dbsync matcher: any doc of the file - its file_meta, times, ... or its file_location
is_doc_of_file(FileUuid) ->
    fun
        (#document{key = Key}) when Key =:= FileUuid ->
            true;
        (#document{value = #file_location{uuid = Uuid}}) when Uuid =:= FileUuid ->
            true;
        (_) ->
            false
    end.


create_regular_files(Config, Node, FilesNum) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Node),
    SpaceName = lfm_test_utils:get_user1_first_space_name(Config),

    {ok, ParentGuid} = lfm_proxy:mkdir(Node, SessId, filename:join(["/", SpaceName, generator:gen_name()])),
    {FileGuids, FileSize} = lists:foldl(fun(_, {AccList, _}) ->
        {Guid, Size} = create_reg_file_in_dir(Config, Node, ParentGuid),
        {[Guid | AccList], Size}
    end, {[], undefined}, lists:seq(1, FilesNum)),
    #{
        parent_guid => ParentGuid,
        file_guids => FileGuids,
        file_size => FileSize
    }.


create_hardlinks_to_files(Config, Node, FileGuids) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Node),
    SpaceName = lfm_test_utils:get_user1_first_space_name(Config),

    {ok, ParentGuid} = lfm_proxy:mkdir(Node, SessId, filename:join(["/", SpaceName, generator:gen_name()])),
    HardlinkGuids = lists:map(fun(FileGuid) -> create_hardlink_in_dir(Config, Node, ParentGuid, FileGuid) end, FileGuids),
    #{
        parent_guid => ParentGuid,
        hardlink_guids => HardlinkGuids
    }.


create_hardlink_in_dir(Config, Node, ParentGuid, TargetFileGuid) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Node),
    {ok, #file_attr{guid = LinkGuid}} = ?assertMatch({ok, _},
        lfm_proxy:make_link(Node, SessId, ?FILE_REF(TargetFileGuid), ?FILE_REF(ParentGuid), generator:gen_name())),
    LinkGuid.


create_reg_file_in_dir(Config, Node, ParentGuid) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Node),
    FileContent = <<"1234567890">>,
    {file_ops_test_utils:create_file(Node, SessId, ParentGuid, generator:gen_name(), FileContent), byte_size(FileContent)}.


verify_hardlinks(Config, NodesSelectors, DirGuids, DirSizes, FileSize) ->
    % DirSizes: list of tuples describe {INodesExpectedCount, LinksExpectedCount} for each dir
    ct:print("Verify existing hardlinks stats"),
    verify_hardlinks_stats_enabled(Config, NodesSelectors, DirGuids, DirSizes, FileSize),
    disable(Config),
    enable(Config),
    ct:print("Verify reinitialized hardlinks stats"),
    verify_hardlinks_stats_enabled(Config, NodesSelectors, DirGuids, DirSizes, FileSize).


verify_hardlinks_stats_enabled(_Config, [], _DirGuids, _DirSizes, _FileSize) ->
    ok;

verify_hardlinks_stats_enabled(Config, [NodesSelector | NodesSelectors], DirGuids, DirSizes, FileSize) ->
    verify_hardlinks_stats_enabled(Config, NodesSelector, DirGuids, DirSizes, FileSize),
    verify_hardlinks_stats_enabled(Config, NodesSelectors, DirGuids, DirSizes, FileSize);

verify_hardlinks_stats_enabled(Config, NodesSelector, DirGuids, DirSizes, FileSize) ->
    ct:print("Verify hardlinks stats for nodes: ~tp", [NodesSelector]),
    SpaceDirGuid = space_dir:guid(lfm_test_utils:get_user1_first_space_id(Config)),

    lists:foreach(fun
        ({Guid, {INodesExpected, LinksExpected}}) ->
            ct:print("Verify hardlinks stats for dir: ~tp", [Guid]),
            check_dir_stats(Config, NodesSelector, Guid, #{
                ?REG_FILE_AND_LINK_COUNT => LinksExpected,
                ?DIR_COUNT => 0,
                ?FILE_ERROR_COUNT => 0,
                ?DIR_ERROR_COUNT => 0,
                ?VIRTUAL_SIZE => INodesExpected * FileSize,
                ?LOGICAL_SIZE => LinksExpected * FileSize,
                ?PHYSICAL_SIZE_KEY(Config, NodesSelector) =>
                    ?PHYSICAL_SIZE_VALUE(NodesSelector, INodesExpected * FileSize)
            });
        ({Guid, {INodesExpected, LinksExpected, SubdirsExpected}}) ->
            ct:print("Verify hardlinks stats for dir: ~tp", [Guid]),
            check_dir_stats(Config, NodesSelector, Guid, #{
                ?REG_FILE_AND_LINK_COUNT => LinksExpected,
                ?DIR_COUNT => SubdirsExpected,
                ?FILE_ERROR_COUNT => 0,
                ?DIR_ERROR_COUNT => 0,
                ?VIRTUAL_SIZE => INodesExpected * FileSize,
                ?LOGICAL_SIZE => LinksExpected * FileSize,
                ?PHYSICAL_SIZE_KEY(Config, NodesSelector) =>
                    ?PHYSICAL_SIZE_VALUE(NodesSelector, INodesExpected * FileSize)
            })
    end, lists:zip(DirGuids, DirSizes)),

    {INodesExpectedSum, LinksExpectedSum, SubdirsExpectedSum} =
        lists:foldl(fun
            ({DirINodesExpected, DirLinksExpected}, {Acc1, Acc2, Acc3}) ->
                {Acc1 + DirINodesExpected, Acc2 + DirLinksExpected, Acc3};
            ({DirINodesExpected, DirLinksExpected, DirSubdirsExpected}, {Acc1, Acc2, Acc3}) ->
                {Acc1 + DirINodesExpected, Acc2 + DirLinksExpected, Acc3 + DirSubdirsExpected}
        end, {0, 0, 0}, DirSizes),

    ct:print("Verify hardlinks stats for space"),
    check_dir_stats(Config, NodesSelector, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => LinksExpectedSum,
        ?DIR_COUNT => length(DirGuids) + SubdirsExpectedSum,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => INodesExpectedSum * FileSize,
        ?LOGICAL_SIZE => LinksExpectedSum * FileSize,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) =>
            ?PHYSICAL_SIZE_VALUE(NodesSelector, INodesExpectedSum * FileSize)
    }).


verify_after_delete_of_opened_file(Config, NodesSelectors, DirGuids, DirSizes, DeletedFilesCount, FileSize) ->
    ct:print("Verify files stats after delete of opened file"),
    verify_hardlinks_stats_enabled(Config, NodesSelectors, DirGuids, DirSizes, FileSize),
    verify_opened_deleted_files_stats_enabled(Config, NodesSelectors, DeletedFilesCount, FileSize),
    disable(Config),
    enable(Config),
    ct:print("Verify reinitialized stats after delete of opened file"),
    verify_hardlinks_stats_enabled(Config, NodesSelectors, DirGuids, DirSizes, FileSize),
    verify_opened_deleted_files_stats_enabled(Config, NodesSelectors, DeletedFilesCount, FileSize).


verify_opened_deleted_files_stats_enabled(_Config, [], _FilesExpected, _FileSize) ->
    ok;

verify_opened_deleted_files_stats_enabled(Config, [NodesSelector | NodesSelectors], FilesExpected, FileSize) ->
    verify_opened_deleted_files_stats_enabled(Config, NodesSelector, FilesExpected, FileSize),
    verify_opened_deleted_files_stats_enabled(Config, NodesSelectors, FilesExpected, FileSize);

verify_opened_deleted_files_stats_enabled(Config, NodesSelector, FilesExpected, FileSize) ->
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    TmpDirGuid = tmp_dir:guid(SpaceId),
    ct:print("Verify opened deleted files stats for nodes ~tp", [NodesSelector]),
    check_dir_stats(Config, NodesSelector, TmpDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => FilesExpected,
        ?DIR_COUNT => 1,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => FilesExpected * FileSize,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) =>
            ?PHYSICAL_SIZE_VALUE(NodesSelector, FilesExpected * FileSize)
    }).


multiprovider_test(Config) ->
    SpaceDirGuid = space_dir:guid(lfm_test_utils:get_user1_first_space_id(Config)),

    create_initial_file_tree_and_fill_files(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, enabled),

    lists:foreach(fun(NodesSelector) ->
        check_initial_dir_stats(Config, NodesSelector)
    end, [?PROVIDER_CREATING_FILES_NODES_SELECTOR, ?PROVIDER_DELETING_FILES_NODES_SELECTOR]),

    check_update_times(Config, [?PROVIDER_CREATING_FILES_NODES_SELECTOR, ?PROVIDER_DELETING_FILES_NODES_SELECTOR]),

    % Read from file on PROVIDER_DELETING_FILES to check if physical size is calculated properly
    read_from_file(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, [1, 1, 1], [1], 10),
    check_dir_stats(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, [1, 1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 12,
        ?DIR_COUNT => 3,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 104,
        ?LOGICAL_SIZE => 104,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR) => 10
    }),

    % Write 20 bytes to file on PROVIDER_DELETING_FILES to decrease the file's physical size on PROVIDER_CREATING_FILES
    % The file ([1, 1, 1], [1]) was previously 30 bytes on storage on PROVIDER_CREATING_FILES
    % The physical size of directory ([1, 1, 1]) was previously 104 bytes on PROVIDER_CREATING_FILES
    % The physical size of space was previously 1334 bytes on PROVIDER_CREATING_FILES
    % Physical size of directory and space should be 20 bytes on PROVIDER_DELETING_FILES and 20 bytes less than before
    % on PROVIDER_CREATING_FILES (20 bytes were invalidated)
    write_to_file(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, [1, 1, 1], [1], 20),
    check_dir_stats(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, [1, 1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 12,
        ?DIR_COUNT => 3,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 104,
        ?LOGICAL_SIZE => 104,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR) => 20
    }),
    check_dir_stats(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, [1, 1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 12,
        ?DIR_COUNT => 3,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 104,
        ?LOGICAL_SIZE => 104,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR) => 84
    }),
    check_dir_stats(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 363,
        ?DIR_COUNT => 120,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 1334,
        ?LOGICAL_SIZE => 1334,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR) => 20
    }),
    check_dir_stats(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 363,
        ?DIR_COUNT => 120,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 1334,
        ?LOGICAL_SIZE => 1334,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR) => 1314
    }).


multiprovider_trash_test(Config) ->
    create_initial_file_tree_and_fill_files(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, enabled),

    lists:foreach(fun(NodesSelector) ->
        check_initial_dir_stats(Config, NodesSelector)
    end, [?PROVIDER_CREATING_FILES_NODES_SELECTOR, ?PROVIDER_DELETING_FILES_NODES_SELECTOR]),

    check_update_times(Config, [?PROVIDER_CREATING_FILES_NODES_SELECTOR, ?PROVIDER_DELETING_FILES_NODES_SELECTOR]),

    [Worker | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),
    {ok, GuidsAndNames} = ?assertMatch({ok, _}, lfm_proxy:get_children(Worker, SessId, ?FILE_REF(SpaceDirGuid), 0, 100)),

    lists:foreach(fun({Guid, _}) ->
        {ok, ChildrenGuidsAndNames} = ?assertMatch({ok, _}, lfm_proxy:get_children(Worker, SessId, ?FILE_REF(Guid), 0, 100)),
        lists:foreach(fun({ChildGuid, _}) ->
            ?assertEqual(ok, lfm_proxy:rm_recursive(Worker, SessId, {uuid, file_id:guid_to_uuid(ChildGuid)}))
        end, ChildrenGuidsAndNames),

        ?assertEqual(ok, lfm_proxy:rm_recursive(Worker, SessId, {uuid, file_id:guid_to_uuid(Guid)}))
    end, GuidsAndNames),

    lists:foreach(fun(NodesSelector) ->
        ct:print("Checking node ~tp", [NodesSelector]),
        CheckFun = fun() ->
            [W | _] = ?config(NodesSelector, Config),
            SpaceStats = rpc:call(W, dir_size_stats, get_stats, [SpaceDirGuid]),
            TrashStats = rpc:call(W, dir_size_stats, get_stats, [trash_dir:guid(SpaceId)]),
            HighestLevelDirStats = lists:map(fun({Guid, _}) ->
                rpc:call(W, dir_size_stats, get_stats, [Guid])
            end, GuidsAndNames),
            [SpaceStats, TrashStats | HighestLevelDirStats]
        end,
        EmptyDirStats = #{
            ?REG_FILE_AND_LINK_COUNT => 0,
            ?DIR_COUNT => 0,
            ?FILE_ERROR_COUNT => 0,
            ?DIR_ERROR_COUNT => 0,
            ?VIRTUAL_SIZE => 0,
            ?LOGICAL_SIZE => 0,
            ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => 0
        },
        ExpectedResult = lists:duplicate(length(GuidsAndNames) + 2, {ok, EmptyDirStats}),
        ?assertEqual(ExpectedResult, CheckFun(), ?ATTEMPTS)
    end, [?PROVIDER_DELETING_FILES_NODES_SELECTOR, ?PROVIDER_CREATING_FILES_NODES_SELECTOR]).


transfer_after_enabling_test(Config) ->
    [WorkerCreatingFiles | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    [WorkerWithDelayedInit | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, WorkerCreatingFiles),
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SpaceDirGuid = space_dir:guid(SpaceId),

    ?assertEqual(ok, rpc:call(WorkerCreatingFiles, dir_stats_service_state, enable, [SpaceId])),
    ?assertEqual(enabled,
        rpc:call(WorkerCreatingFiles, dir_stats_service_state, get_extended_status, [SpaceId]), ?ATTEMPTS),
    create_initial_file_tree_and_fill_files(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, initializing),
    check_initial_dir_stats(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR),


    ProviderWithDelayedInitId = rpc:call(WorkerWithDelayedInit, oneprovider, get_id_or_undefined, []),
    ?assertEqual(ok, rpc:call(WorkerWithDelayedInit, dir_stats_service_state, enable, [SpaceId])),
    check_initial_dir_stats(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR),
    ?assertMatch({ok, _},
        opt_transfers:schedule_file_replication(WorkerCreatingFiles, SessId, #file_ref{guid = SpaceDirGuid}, ProviderWithDelayedInitId)),
    check_filled_tree(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR).


enabling_for_empty_space_test(Config) ->
    enable(Config),
    verify_collecting_status(Config, enabled),
    create_initial_file_tree_and_fill_files(Config, op_worker_nodes, initializing),
    check_initial_dir_stats(Config, op_worker_nodes),
    check_update_times(Config, [op_worker_nodes]).


enabling_for_not_empty_space_test(Config) ->
    create_initial_file_tree_and_fill_files(Config, op_worker_nodes, disabled),
    enable(Config),
    verify_collecting_status(Config, enabled),
    check_initial_dir_stats(Config, op_worker_nodes),
    check_update_times(Config, [op_worker_nodes]).


enabling_large_dirs_test(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),
    Structure = [{3, 2000}, {3, 300}],
    lfm_test_utils:create_files_tree(Worker, SessId, Structure, SpaceDirGuid),

    enable(Config),
    verify_collecting_status(Config, enabled),

    check_dir_stats(Config, op_worker_nodes, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 2900,
        ?DIR_COUNT => 12,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 0
    }).


enabling_during_writing_test(Config) ->
    create_initial_file_tree(Config, op_worker_nodes, disabled),
    enable(Config),
    fill_files(Config, op_worker_nodes),
    check_initial_dir_stats(Config, op_worker_nodes),
    check_update_times(Config, [op_worker_nodes]).


race_with_file_adding_test(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),
    OnSpaceChildrenListed = fun() ->
        lfm_test_utils:create_and_write_file(Worker, SessId, SpaceDirGuid, <<"test_raced_file">>, 0, {rand_content, 10})
    end,
    test_with_race_base(Config, SpaceDirGuid, OnSpaceChildrenListed, #{
        ?REG_FILE_AND_LINK_COUNT => 22,
        ?DIR_COUNT => 21,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 10,
        ?LOGICAL_SIZE => 10,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 10
    }).


race_with_file_writing_test(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),
    OnSpaceChildrenListed = fun() ->
        Guid = resolve_guid(Config, op_worker_nodes, [], [1]),
        lfm_test_utils:write_file(Worker, SessId, Guid, {rand_content, 10})
    end,
    test_with_race_base(Config, SpaceDirGuid, OnSpaceChildrenListed, #{
        ?REG_FILE_AND_LINK_COUNT => 21,
        ?DIR_COUNT => 21,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 10,
        ?LOGICAL_SIZE => 10,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 10
    }).


race_with_subtree_adding_test(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    OnSpaceChildrenListed = fun() ->
        TestDirGuid = resolve_guid(Config, op_worker_nodes, [1], []),

        Guids = lists:map(fun(Seq) ->
            SeqBin = integer_to_binary(Seq),
            {ok, CreatedDirGuid} = ?assertMatch({ok, _},
                lfm_proxy:mkdir(Worker, SessId, TestDirGuid, <<"test_dir", SeqBin/binary>>, 8#777)),
            CreatedDirGuid
        end, lists:seq(1, 10)),

        lists:foreach(fun(Guid) ->
            timer:sleep(2000),
            ?assertMatch({ok, _}, lfm_proxy:mkdir(Worker, SessId, Guid, <<"test_dir">>, 8#777))
        end, Guids)
    end,
    test_with_race_base(Config, [1], OnSpaceChildrenListed, #{
        ?REG_FILE_AND_LINK_COUNT => 21,
        ?DIR_COUNT => 41,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 0
    }).


race_with_subtree_filling_with_data_test(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    OnSpaceChildrenListed = fun() ->
        TestDirGuid = resolve_guid(Config, op_worker_nodes, [1], []),
        TestDir2Guid = resolve_guid(Config, op_worker_nodes, [1, 1], []),

        lists:foreach(fun(Seq) ->
            SeqBin = integer_to_binary(Seq),
            timer:sleep(2000),
            lfm_test_utils:create_and_write_file(
                Worker, SessId, TestDirGuid, <<"test_file", SeqBin/binary>>, 0, {rand_content, 10}),
            lfm_test_utils:create_and_write_file(
                Worker, SessId, TestDir2Guid, <<"test_file2", SeqBin/binary>>, 0, {rand_content, 10})
        end, lists:seq(1, 10))
    end,
    test_with_race_base(Config, [1], OnSpaceChildrenListed, #{
        ?REG_FILE_AND_LINK_COUNT => 41,
        ?DIR_COUNT => 21,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 200,
        ?LOGICAL_SIZE => 200,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 200
    }).


test_with_race_base(Config, TestDirIdentifier, OnSpaceChildrenListed, ExpectedSpaceStats) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),

    Structure = [{3, 3}, {3, 3}, {1, 1}],
    lfm_test_utils:create_files_tree(Worker, SessId, Structure, SpaceDirGuid),

    TestDirGuid = case is_list(TestDirIdentifier) of
        true -> resolve_guid(Config, op_worker_nodes, TestDirIdentifier, []);
        _ -> TestDirIdentifier
    end,
    TestDirUuid = file_id:guid_to_uuid(TestDirGuid),

    Tag = mock_file_listing(Config, TestDirUuid, 1000),
    enable(Config),
    execute_file_listing_hook(Tag, OnSpaceChildrenListed),

    check_dir_stats(Config, op_worker_nodes, SpaceDirGuid, ExpectedSpaceStats),
    verify_collecting_status(Config, enabled).


race_with_file_adding_to_large_dir_test(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),
    Structure = [{3, 2000}, {3, 3}],
    lfm_test_utils:create_files_tree(Worker, SessId, Structure, SpaceDirGuid),

    Tag = mock_file_listing(Config, file_id:guid_to_uuid(SpaceDirGuid), 10),
    enable(Config),
    OnSpaceChildrenListed = fun() ->
        lfm_test_utils:create_and_write_file(Worker, SessId, SpaceDirGuid, <<"test_raced_file">>, 0, {rand_content, 10})
    end,
    execute_file_listing_hook(Tag, OnSpaceChildrenListed),

    verify_collecting_status(Config, enabled),
    check_dir_stats(Config, op_worker_nodes, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 2010,
        ?DIR_COUNT => 12,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 10,
        ?LOGICAL_SIZE => 10,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 10
    }).


multiple_status_change_test(Config) ->
    create_initial_file_tree_and_fill_files(Config, op_worker_nodes, disabled),

    enable(Config),
    enable(Config),
    enable(Config),
    verify_collecting_status(Config, enabled),

    disable(Config),
    disable(Config),
    disable(Config),
    verify_collecting_status(Config, disabled),

    [Worker | _] = ?config(op_worker_nodes, Config),
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    StatusChangesWithTimestamps = rpc:call(
        Worker, dir_stats_service_state, get_status_change_timestamps, [SpaceId]),
    StatusChanges = lists:map(
        fun({StatusChangeDescription, _Timestamp}) -> StatusChangeDescription end, StatusChangesWithTimestamps),
    ExpectedStatusChanges = [disabled, stopping, enabled],
    ?assertEqual(ExpectedStatusChanges, StatusChanges),

    enable(Config),
    disable(Config),
    verify_collecting_status(Config, disabled),

    enable(Config),
    disable(Config),
    enable(Config),
    disable(Config),
    enable(Config),
    enable(Config),
    verify_collecting_status(Config, enabled),

    disable(Config),
    enable(Config),
    verify_collecting_status(Config, enabled),

    check_initial_dir_stats(Config, op_worker_nodes),
    check_update_times(Config, [op_worker_nodes]),

    {ok, InitializationTime} = ?assertMatch({ok, _},
        rpc:call(Worker, dir_stats_service_state, get_last_initialization_timestamp_if_in_enabled_status, [SpaceId])),
    [{_, EnablingTime2}, {_, InitializationTime2} | _] = rpc:call(
        Worker, dir_stats_service_state, get_status_change_timestamps, [SpaceId]),
    ?assertEqual(InitializationTime, InitializationTime2),
    ?assert(EnablingTime2 >= InitializationTime),

    disable(Config),
    enable(Config),
    disable(Config),
    disable(Config),
    enable(Config),
    disable(Config),
    verify_collecting_status(Config, disabled),

    StatusChangesWithTimestamps2 = rpc:call(
        Worker, dir_stats_service_state, get_status_change_timestamps, [SpaceId]),
    [{_, LastChangeTime} | _] = StatusChangesWithTimestamps2,
    lists:foldl(fun({_, Timestamp}, TimestampToCompare) ->
        ?assert(TimestampToCompare >= Timestamp),
        Timestamp
    end, LastChangeTime, StatusChangesWithTimestamps2),

    ?assertEqual(?ERR_DIR_STATS_DISABLED_FOR_SPACE,
        rpc:call(Worker, dir_stats_service_state, get_last_initialization_timestamp_if_in_enabled_status, [SpaceId])).


adding_file_when_disabled_test(Config) ->
    create_initial_file_tree_and_fill_files(Config, op_worker_nodes, disabled),
    enable(Config),
    verify_collecting_status(Config, enabled),
    check_initial_dir_stats(Config, op_worker_nodes),

    disable(Config),
    verify_collecting_status(Config, disabled),
    [Worker | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),
    lfm_test_utils:create_and_write_file(Worker, SessId, SpaceDirGuid, <<"test_file">>, 0, {rand_content, 10}),

    enable(Config),
    verify_collecting_status(Config, enabled),
    check_dir_stats(Config, op_worker_nodes, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 364,
        ?DIR_COUNT => 120,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 1344,
        ?LOGICAL_SIZE => 1344,
        ?PHYSICAL_SIZE_KEY(Config, op_worker_nodes) => 1344
    }),
    check_update_times(Config, [op_worker_nodes]).


restart_test(Config) ->
    enable(Config),

    reset_restart_hooks(Config),
    hang_stopping(Config),
    execute_restart_hooks(Config),
    verify_collecting_status(Config, disabled),

    enable(Config),
    verify_collecting_status(Config, enabled),

    hang_stopping(Config),
    execute_restart_hooks(Config),
    verify_collecting_status(Config, stopping), % restarts hooks have been executed once so they have no effect

    reset_restart_hooks(Config),
    execute_restart_hooks(Config),
    verify_collecting_status(Config, disabled).


parallel_write_test(Config, SleepOnWrite, InitialFileSize, OverrideInitialBytes) ->
    [Worker | _] = ?config(?PROVIDER_CREATING_FILES_NODES_SELECTOR, Config),
    [WorkerProvider2 | _] = ?config(?PROVIDER_DELETING_FILES_NODES_SELECTOR, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),

    check_space_dir_values_map_and_time_series_collection(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 0,
        ?DIR_COUNT => 0,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR) => 0
    }, true, enabled),

    % Create files and fill using 100 processes (spawn is hidden in pmap)
    lfm_test_utils:create_files_tree(Worker, SessId, [{5, 20}], SpaceDirGuid, InitialFileSize),
    WriteAnswers = lists_utils:pmap(fun(N) ->
        FileNum = N div 5 + 1,
        ChunkNum = N rem 5,

        case SleepOnWrite of
            true -> timer:sleep(timer:seconds(20 - ChunkNum * 4));
            false -> ok
        end,

        Offset = case OverrideInitialBytes of
            true -> ChunkNum * 1000;
            false -> InitialFileSize + ChunkNum * 1000
        end,
        write_to_file(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, [], [FileNum], 1000, Offset)
    end, lists:seq(0, 99)),
    ?assert(lists:all(fun(Ans) -> Ans =:= ok end, WriteAnswers)),

    FileSize = case OverrideInitialBytes of
        true -> 5000;
        false -> InitialFileSize + 5000
    end,

    % Check stats on both providers
    check_dir_stats(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 20,
        ?DIR_COUNT => 5,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 20 * FileSize,
        ?LOGICAL_SIZE => 20 * FileSize,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_CREATING_FILES_NODES_SELECTOR) => 20 * FileSize
    }),
    check_dir_stats(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 20,
        ?DIR_COUNT => 5,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 20 * FileSize,
        ?LOGICAL_SIZE => 20 * FileSize,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR) => 0
    }),

    % Read files using 20 processes (spawn is hidden in pmap)
    ReadAnswers = lists_utils:pmap(fun(FileNum) ->
        % Check blocks visibility on reading provider before reading from file
        % Guid is resolved using path so it is possible that resolve_guid fails even if file is seen in statistics
        FileGuid = resolve_guid(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, [], [FileNum], ?ATTEMPTS),
        GetBlocks = fun() ->
            % @TODO VFS-9498 use distribution after replication uses fetched file location instead of dbsynced
            case opt_file_metadata:get_local_knowledge_of_remote_provider_blocks(WorkerProvider2, FileGuid, opw_test_rpc:get_provider_id(Worker)) of
                {ok, Blocks} -> Blocks;
                {error, _} = Error -> Error
            end
        end,
        ?assertEqual([[0, FileSize]], GetBlocks(), ?ATTEMPTS),

        Bytes = read_from_file(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, [], [FileNum], FileSize),
        byte_size(Bytes)
    end, lists:seq(1, 20)),
    ?assert(lists:all(fun(Ans) -> Ans =:= FileSize end, ReadAnswers)),

    % Check stats after reading
    check_dir_stats(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 20,
        ?DIR_COUNT => 5,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 20 * FileSize,
        ?LOGICAL_SIZE => 20 * FileSize,
        ?PHYSICAL_SIZE_KEY(Config, ?PROVIDER_DELETING_FILES_NODES_SELECTOR) => 20 * FileSize
    }).


local_opened_file_deletion_closing_race_base(Config, FilesNum) ->
    enable(Config),
    [Node | _] = ?config(op_worker_nodes, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Node),
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SpaceDirGuid = space_dir:guid(SpaceId),
    
    Funs = lists:flatmap(fun(_) ->
        {ok, {FileGuid, Handle}} = lfm_proxy:create_and_open(Node, SessId, SpaceDirGuid, generator:gen_name(), ?DEFAULT_FILE_MODE),
        lfm_proxy:write(Node, Handle, 0, crypto:strong_rand_bytes(8)),
        [
            fun() -> ok = lfm_proxy:unlink(Node, SessId, #file_ref{guid = FileGuid}) end,
            fun() -> ok = lfm_proxy:close(Node, Handle) end
        ]
    end, lists:seq(1, FilesNum)),
    ExpectedSize = FilesNum * 8,
    ?assertMatch({ok, #{?VIRTUAL_SIZE := ExpectedSize, ?LOGICAL_SIZE := ExpectedSize}},
        rpc:call(Node, dir_size_stats, get_stats, [SpaceDirGuid]), ?ATTEMPTS),
    lists_utils:pforeach(fun(Fun) -> Fun() end, Funs),
    ?assertMatch({ok, #{?VIRTUAL_SIZE := 0, ?LOGICAL_SIZE := 0}}, rpc:call(Node, dir_size_stats, get_stats, [SpaceDirGuid]), ?ATTEMPTS).


%%%===================================================================
%%% Init and teardown
%%%===================================================================

init(Config) ->
    [Worker | _] = Workers = ?config(op_worker_nodes, Config),

    {ok, MinimalSyncRequest} = test_utils:get_env(Worker, op_worker, minimal_sync_request),
    test_utils:set_env(Workers, op_worker, minimal_sync_request, 1),
    [{default_minimal_sync_request, MinimalSyncRequest} | Config].


init_and_enable_for_new_space(Config) ->
    UpdatedConfig = init(Config),
    enable(UpdatedConfig),
    verify_collecting_status(Config, enabled),
    UpdatedConfig.


teardown(Config) ->
    teardown(Config, lfm_test_utils:get_user1_first_space_id(Config), true).


teardown(Config, SpaceId, CleanSpace) ->
    Workers = ?config(op_worker_nodes, Config),
    SpaceDirGuid = space_dir:guid(SpaceId),

    case CleanSpace of
        true -> clean_space_and_verify_stats(Config);
        false -> ok
    end,

    disable(Config),
    verify_collecting_status(Config, disabled),

    lists:foreach(fun(W) ->
        ?assertEqual(ok, rpc:call(W, dir_stats_service_state, clean, [SpaceId])),
        delete_stats(W, SpaceDirGuid),
        lists:foreach(fun(Incarnation) ->
            % Clean traverse data (do not assert as not all tests use initialization traverses)
            rpc:call(W, traverse_task, delete_ended, [
                <<"dir_stats_collections_initialization_traverse">>,
                dir_stats_collections_initialization_traverse:gen_task_id(SpaceId, Incarnation)
            ])
        end, lists:seq(1, 200))
    end, initializer:get_different_domain_workers(Config)),

    MinimalSyncRequest = ?config(default_minimal_sync_request, Config),
    test_utils:set_env(Workers, op_worker, minimal_sync_request, MinimalSyncRequest),

    test_utils:mock_unload(Workers, [file_meta, dir_stats_collector]).


%%%===================================================================
%%% Helper functions to be used in various suites to verify statistics
%%%===================================================================

verify_dir_on_provider_creating_files(Config, NodesSelector, Guid) ->
    [Worker | _] = ?config(NodesSelector, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),

    {ok, Children, _} = ?assertMatch({ok, _, _}, lfm_proxy:get_children_attrs(Worker, SessId,
        ?FILE_REF(Guid), #{offset => 0, limit => 100000, tune_for_large_continuous_listing => false})),

    StatsForEmptyDir = #{
        ?REG_FILE_AND_LINK_COUNT => 0,
        ?DIR_COUNT => 0,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => 0
    },
    Expectations = lists:foldl(fun
        (#file_attr{type = ?DIRECTORY_TYPE, guid = ChildGuid}, Acc) ->
            Acc2 = update_expectations_map(Acc, #{?DIR_COUNT => 1}),
            update_expectations_map(Acc2, verify_dir_on_provider_creating_files(Config, NodesSelector, ChildGuid));
        (#file_attr{size = ChildSize, mtime = ChildMTime, ctime = ChildCTime}, Acc) ->
            update_expectations_map(Acc, #{
                ?REG_FILE_AND_LINK_COUNT => 1,
                ?VIRTUAL_SIZE => ChildSize,
                ?LOGICAL_SIZE => ChildSize,
                ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => ChildSize,
                update_time => max(ChildMTime, ChildCTime)
            })
    end, StatsForEmptyDir, Children),

    check_dir_stats(Config, NodesSelector, Guid, maps:remove(update_time, Expectations)),

    VerifyTimes = fun() ->
        try
            {ok, #file_attr{mtime = MTime, ctime = CTime}} = lfm_proxy:stat(Worker, SessId, ?FILE_REF(Guid)),
            CollectorTime = get_dir_update_time_stat(Worker, Guid),
            true = CollectorTime >= max(MTime, CTime),
            % Time for directory should not be earlier than time for any child
            true = CollectorTime >= maps:get(update_time, Expectations, 0),
            {ok, CollectorTime}
        catch
            Error:Reason:Stacktrace ->
                {Error, Reason, Stacktrace}
        end
    end,
    {ok, UpdateTime} = ?assertMatch({ok, _}, VerifyTimes(), ?ATTEMPTS),
    update_expectations_map(Expectations, #{update_time => UpdateTime}).


%%%===================================================================
%%% Internal functions
%%%===================================================================

delete_stats(Worker, Guid) ->
    ?assertEqual(ok, rpc:call(Worker, dir_size_stats, delete_stats, [Guid])),
    ?assertEqual(ok, rpc:call(Worker, dir_stats_collector_metadata, delete, [Guid])).


enable(Config) ->
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    lists:foreach(fun(W) ->
        ?assertEqual(ok, rpc:call(W, dir_stats_service_state, enable, [SpaceId]))
    end, initializer:get_different_domain_workers(Config)).


disable(Config) ->
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    lists:foreach(fun(W) ->
        ?assertEqual(ok, rpc:call(W, dir_stats_service_state, disable, [SpaceId]))
    end, initializer:get_different_domain_workers(Config)).


verify_collecting_status(Config, ExpectedStatus) ->
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    lists:foreach(fun(W) ->
        ?assertEqual(ExpectedStatus,
            rpc:call(W, dir_stats_service_state, get_extended_status, [SpaceId]), ?ATTEMPTS)
    end, initializer:get_different_domain_workers(Config)).


create_initial_file_tree_and_fill_files(Config, NodesSelector, CollectingStatus) ->
    create_initial_file_tree(Config, NodesSelector, CollectingStatus),
    fill_files(Config, NodesSelector).


create_initial_file_tree(Config, NodesSelector, CollectingStatus) ->
    [Worker | _] = ?config(NodesSelector, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),

    check_space_dir_values_map_and_time_series_collection(Config, NodesSelector, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 0,
        ?DIR_COUNT => 0,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => 0
    }, true, CollectingStatus),

    Structure = [{3, 3}, {3, 3}, {3, 3}, {3, 3}, {0, 3}],
    lfm_test_utils:create_files_tree(Worker, SessId, Structure, SpaceDirGuid).


fill_files(Config, NodesSelector) ->
    write_to_file(Config, NodesSelector, [1], [1], 10),
    write_to_file(Config, NodesSelector, [1, 1], [1], 20),
    write_to_file(Config, NodesSelector, [1, 1, 1], [1], 30),
    write_to_file(Config, NodesSelector, [1, 1, 1, 1], [1], 50),
    write_to_file(Config, NodesSelector, [1, 1, 1, 1], [2], 5),
    write_to_file(Config, NodesSelector, [1, 1, 1, 2], [1], 13),
    write_to_file(Config, NodesSelector, [1, 1, 1, 3], [1], 1),
    write_to_file(Config, NodesSelector, [1, 1, 1, 3], [2], 2),
    write_to_file(Config, NodesSelector, [1, 1, 1, 3], [3], 3),
    write_to_file(Config, NodesSelector, [1, 2, 3], [1], 200),
    write_to_file(Config, NodesSelector, [3, 2, 1], [2], 1000).


check_initial_dir_stats(Config, NodesSelector) ->
    check_filled_tree(Config, {initial_size_on_provider, NodesSelector}).


check_filled_tree(Config, NodesSelector) ->
    SpaceDirGuid = lfm_test_utils:get_user1_first_space_dir_guid(Config),

    % all files in paths starting with dir 2 are empty
    check_dir_stats(Config, NodesSelector, [2, 1, 1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 3, 
        ?DIR_COUNT => 0,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => 0
    }),
    check_dir_stats(Config, NodesSelector, [2, 1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 12,
        ?DIR_COUNT => 3,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => 0
    }),
    check_dir_stats(Config, NodesSelector, [2, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 39,
        ?DIR_COUNT => 12,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => 0
    }),
    check_dir_stats(Config, NodesSelector, [2], #{
        ?REG_FILE_AND_LINK_COUNT => 120,
        ?DIR_COUNT => 39,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 0,
        ?LOGICAL_SIZE => 0,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => 0
    }),

    check_dir_stats(Config, NodesSelector, [1, 1, 1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 3, 
        ?DIR_COUNT => 0,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 55,
        ?LOGICAL_SIZE => 55,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => ?PHYSICAL_SIZE_VALUE(NodesSelector, 55)
    }),
    check_dir_stats(Config, NodesSelector, [1, 1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 12,
        ?DIR_COUNT => 3,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 104,
        ?LOGICAL_SIZE => 104,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => ?PHYSICAL_SIZE_VALUE(NodesSelector, 104)
    }),
    check_dir_stats(Config, NodesSelector, [1, 1], #{
        ?REG_FILE_AND_LINK_COUNT => 39,
        ?DIR_COUNT => 12,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 124,
        ?LOGICAL_SIZE => 124,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => ?PHYSICAL_SIZE_VALUE(NodesSelector, 124)
    }),
    check_dir_stats(Config, NodesSelector, [1], #{
        ?REG_FILE_AND_LINK_COUNT => 120,
        ?DIR_COUNT => 39,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 334,
        ?LOGICAL_SIZE => 334,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => ?PHYSICAL_SIZE_VALUE(NodesSelector, 334)
    }),

    % the space dir should have a sum of all statistics
    check_dir_stats(Config, NodesSelector, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 363,
        ?DIR_COUNT => 120,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 1334,
        ?LOGICAL_SIZE => 1334,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => ?PHYSICAL_SIZE_VALUE(NodesSelector, 1334)
    }),
    check_space_dir_values_map_and_time_series_collection(Config, NodesSelector, SpaceDirGuid, #{
        ?REG_FILE_AND_LINK_COUNT => 363,
        ?DIR_COUNT => 120,
        ?FILE_ERROR_COUNT => 0,
        ?DIR_ERROR_COUNT => 0,
        ?VIRTUAL_SIZE => 1334,
        ?LOGICAL_SIZE => 1334,
        ?PHYSICAL_SIZE_KEY(Config, NodesSelector) => ?PHYSICAL_SIZE_VALUE(NodesSelector, 1334)
    }, false, enabled).


check_update_times(Config, NodesSelectors) ->
    FileConstructorsToCheck = [
        {[1, 1, 1, 1], [1]},
        {[1, 1, 1, 1], []},
        {[1, 1, 1], []},
        {[1, 1], []},
        {[1], []}
    ],

    ?assertEqual(ok, check_update_times(Config, NodesSelectors, FileConstructorsToCheck), ?ATTEMPTS).


check_update_times(Config, NodesSelectors, FileConstructorsToCheck) ->
    try
        [UpdateTimesOnFirstProvider | _] = AllUpdateTimes = lists:map(fun(NodesSelector) ->
            lists:map(fun({DirConstructor, FileConstructor}) ->
                resolve_update_times_in_metadata_and_stats(Config, NodesSelector, DirConstructor, FileConstructor)
            end, FileConstructorsToCheck)
        end, NodesSelectors),

        % Check if times for all selectors ale equal
        true = lists:all(fun(NodeUpdateTimes) -> NodeUpdateTimes =:= UpdateTimesOnFirstProvider end, AllUpdateTimes),

        lists:foldl(fun
            ({MetadataTime, not_a_dir}, {MaxMetadataTime, LastCollectorTime}) ->
                {max(MaxMetadataTime, MetadataTime), LastCollectorTime};
            ({MetadataTime, CollectorTime}, {MaxMetadataTime, LastCollectorTime}) ->
                % Time for directory should not be earlier than time for any child
                NewMaxMetadataTime = max(MaxMetadataTime, MetadataTime),
                true = CollectorTime >= NewMaxMetadataTime,
                true = CollectorTime >= LastCollectorTime,
                {NewMaxMetadataTime, CollectorTime}
        end, {0, 0}, UpdateTimesOnFirstProvider),

        ok
    catch
        Error:Reason ->
            {Error, Reason}
    end.


check_space_dir_values_map_and_time_series_collection(
    Config, Selector, SpaceDirGuid, _ExpectedCurrentStats, _IsCollectionEmpty, disabled = _CollectingStatus
) ->
    [Worker | _] = ?config(get_config_nodes_selector(Selector), Config),
    ?assertMatch(?ERR_DIR_STATS_DISABLED_FOR_SPACE, rpc:call(Worker, dir_size_stats, get_stats, [SpaceDirGuid]));

check_space_dir_values_map_and_time_series_collection(
    Config, Selector, SpaceDirGuid, ExpectedCurrentStats, IsCollectionEmpty, CollectingStatus
) ->
    Attempts = case CollectingStatus of
        enabled -> 1;
        initializing -> ?ATTEMPTS
    end,
    [Worker | _] = ?config(get_config_nodes_selector(Selector), Config),
    {ok, CurrentStats} = ?assertMatch({ok, _}, rpc:call(Worker, dir_size_stats, get_stats, [SpaceDirGuid]), ?ATTEMPTS),
    {ok, #time_series_layout_get_result{layout = TimeStatsLayout}} = ?assertMatch({ok, _}, 
        rpc:call(Worker, dir_size_stats, browse_historical_stats_collection, [SpaceDirGuid, #time_series_layout_get_request{}])),
    {ok, #time_series_slice_get_result{slice = TimeStats}} = ?assertMatch({ok, _}, 
        rpc:call(Worker, dir_size_stats, browse_historical_stats_collection, [SpaceDirGuid, #time_series_slice_get_request{layout = TimeStatsLayout}]), Attempts),

    ?assertEqual(ExpectedCurrentStats, CurrentStats),

    case IsCollectionEmpty of
        true ->
            maps:foreach(fun(_TimeSeriesName, WindowsPerMetric) ->
                ?assertEqual(lists:duplicate(4, 0),
                    lists:map(fun([#window_info{value = Value}]) -> Value end, maps:values(WindowsPerMetric)))
            end, TimeStats);
        false ->
            maps:foreach(fun(_TimeSeriesName, WindowsPerMetric) ->
                ?assertEqual(4, maps:size(WindowsPerMetric))
            end, TimeStats)
    end.


check_dir_stats(Config, Selector, Guid, ExpectedMap) when is_binary(Guid) ->
    [Worker | _] = ?config(get_config_nodes_selector(Selector), Config),
    ?assertEqual({ok, ExpectedMap}, rpc:call(Worker, dir_size_stats, get_stats, [Guid]), ?ATTEMPTS);

check_dir_stats(Config, Selector, DirConstructor, ExpectedMap) ->
    NodesSelector = get_config_nodes_selector(Selector),
    Guid = resolve_guid(Config, NodesSelector, DirConstructor, []),
    check_dir_stats(Config, NodesSelector, Guid, ExpectedMap).


read_from_file(Config, NodesSelector, DirConstructor, FileConstructor, BytesCount) ->
    [Worker | _] = ?config(NodesSelector, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    Guid = resolve_guid(Config, NodesSelector, DirConstructor, FileConstructor),
    lfm_test_utils:read_file(Worker, SessId, Guid, BytesCount).


write_to_file(Config, NodesSelector, DirConstructor, FileConstructor, BytesCount) ->
    write_to_file(Config, NodesSelector, DirConstructor, FileConstructor, BytesCount, 0).


write_to_file(Config, NodesSelector, DirConstructor, FileConstructor, BytesCount, Offset) ->
    [Worker | _] = ?config(NodesSelector, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    Guid = resolve_guid(Config, NodesSelector, DirConstructor, FileConstructor),
    lfm_test_utils:write_file(Worker, SessId, Guid, Offset, {rand_content, BytesCount}).


resolve_guid(Config, NodesSelector, DirConstructor, FileConstructor) ->
    resolve_guid(Config, NodesSelector, DirConstructor, FileConstructor, 1).

resolve_guid(Config, NodesSelector, DirConstructor, FileConstructor, Attempts) ->
    #file_attr{guid = Guid} = resolve_attrs(Config, NodesSelector, DirConstructor, FileConstructor, Attempts),
    Guid.


resolve_update_times_in_metadata_and_stats(Config, NodesSelector, DirConstructor, FileConstructor) ->
    #file_attr{guid = Guid, mtime = MTime, ctime = CTime} =
        resolve_attrs(Config, NodesSelector, DirConstructor, FileConstructor, 1),

    DirUpdateTime = case FileConstructor of
        [] ->
            [Worker | _] = ?config(NodesSelector, Config),
            get_dir_update_time_stat(Worker, Guid);
        _ ->
            not_a_dir
    end,

    {max(MTime, CTime), DirUpdateTime}.


resolve_attrs(Config, NodesSelector, DirConstructor, FileConstructor, Attempts) ->
    [Worker | _] = ?config(NodesSelector, Config),
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    SpaceName = lfm_test_utils:get_user1_first_space_name(Config),

    DirPath = build_path(filename:join([<<"/">>, SpaceName]), DirConstructor, "dir"),
    Path = build_path(DirPath, FileConstructor, "file"),
    {ok, Attrs} = ?assertMatch({ok, _}, lfm_proxy:stat(Worker, SessId, {path, Path}), Attempts),
    Attrs.


build_path(PathBeginning, Constructor, NamePrefix) ->
    lists:foldl(fun(DirNum, Acc) ->
        ChildName = str_utils:format_bin("~ts_~tp", [NamePrefix, DirNum]),
        filename:join([Acc, ChildName])
    end, PathBeginning, Constructor).


update_expectations_map(Map, DiffMap) ->
    maps:fold(fun
        (update_time, NewTime, Acc) -> maps:update_with(update_time, fun(Value) -> max(Value, NewTime) end, 0, Acc);
        (Key, Diff, Acc) -> maps:update_with(Key, fun(Value) -> Value + Diff end, Acc)
    end, Map, DiffMap).


get_dir_update_time_stat(Worker, Guid) ->
    {ok, CollectorTime} = rpc:call(Worker, dir_update_time_stats, get_update_time, [Guid]),
    CollectorTime.


mock_file_listing(Config, Uuid, SleepTime) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    Master = self(),
    Tag = make_ref(),
    ok = test_utils:mock_new(Worker, file_listing, [passthrough]),
    ok = test_utils:mock_expect(Worker, file_listing, list, fun
        (FileUuid, ListOpts) when FileUuid =:= Uuid ->
            Ans = meck:passthrough([FileUuid, ListOpts]),
            Master ! {space_children_listed, Tag},
            timer:sleep(SleepTime),
            Ans;
        (FileUuid, ListOpts) ->
            meck:passthrough([FileUuid, ListOpts])
    end),
    Tag.


execute_file_listing_hook(Tag, Hook) ->
    MessageReceived = receive
        {space_children_listed, Tag} ->
            Hook(),
            ok
    after
        10000 -> timeout
    end,
    ?assertEqual(ok, MessageReceived).


hang_stopping(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    ok = test_utils:mock_new(Worker, dir_stats_collector, [passthrough]),
    ok = test_utils:mock_expect(Worker, dir_stats_collector, stop_collecting, fun(_SpaceId) -> ok end),
    
    disable(Config),
    test_utils:mock_unload(Worker, [dir_stats_collector]),
    verify_collecting_status(Config, stopping).


execute_restart_hooks(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    ?assertEqual(ok, rpc:call(Worker, restart_hooks, maybe_execute_hooks, [])).


reset_restart_hooks(Config) ->
    [Worker | _] = ?config(op_worker_nodes, Config),
    ?assertEqual(ok, rpc:call(Worker, node_cache, clear, [restart_hooks_status])).


clean_space_and_verify_stats(Config) ->
    [Worker2 | _] = Workers = ?config(op_worker_nodes, Config),
    SpaceId = lfm_test_utils:get_user1_first_space_id(Config),
    SpaceDirGuid = space_dir:guid(SpaceId),

    lfm_test_utils:clean_space([Worker2], SpaceId, 30),
    lists:foreach(fun(Worker) ->
        case rpc:call(Worker, dir_stats_service_state, get_extended_status, [SpaceId]) of
            enabled ->
                {ok, StorageId} = rpc:call(Worker, space_logic, get_local_supporting_storage, [SpaceId]),
                ?assertEqual({ok, #{
                    ?REG_FILE_AND_LINK_COUNT => 0,
                    ?DIR_COUNT => 0,
                    ?FILE_ERROR_COUNT => 0,
                    ?DIR_ERROR_COUNT => 0,
                    ?VIRTUAL_SIZE => 0,
                    ?LOGICAL_SIZE => 0,
                    ?PHYSICAL_SIZE(StorageId) => 0
                }}, rpc:call(Worker, dir_size_stats, get_stats, [SpaceDirGuid]), ?ATTEMPTS),

                TmpDirGuid = tmp_dir:guid(SpaceId),
                ?assertEqual({ok, #{
                    ?REG_FILE_AND_LINK_COUNT => 0,
                    ?DIR_COUNT => 1, % includes dir for opened deleted dirs (created with space)
                    ?FILE_ERROR_COUNT => 0,
                    ?DIR_ERROR_COUNT => 0,
                    ?VIRTUAL_SIZE => 0,
                    ?LOGICAL_SIZE => 0,
                    ?PHYSICAL_SIZE(StorageId) => 0
                }}, rpc:call(Worker, dir_size_stats, get_stats, [TmpDirGuid]), ?ATTEMPTS);
            _ ->
                ok
        end
    end, Workers).


append_files(Config, Worker, Guids, CurrentSize) ->
    SessId = lfm_test_utils:get_user1_session_id(Config, Worker),
    BytesToAppend = 10,
    lists:foreach(fun(Guid) ->
        lfm_test_utils:write_file(Worker, SessId, Guid, CurrentSize, {rand_content, BytesToAppend})
    end, Guids),
    CurrentSize + BytesToAppend.


get_config_nodes_selector({_NodeType, ConfigNodeSelector}) ->
    ConfigNodeSelector;
get_config_nodes_selector(ConfigNodeSelector) ->
    ConfigNodeSelector.