%%%-------------------------------------------------------------------
%%% @author Mateusz Paciorek
%%% @copyright (C) 2016 ACK CYFRONET AGH
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% This test suite verifies correct behaviour of rename
%%% @end
%%%-------------------------------------------------------------------
-module(rename_test_SUITE).
-author("Mateusz Paciorek").

-include("global_definitions.hrl").
-include("modules/events/definitions.hrl").
-include("modules/fslogic/acl.hrl").
-include("modules/fslogic/fslogic_common.hrl").
-include("modules/fslogic/file_attr.hrl").
-include("modules/logical_file_manager/lfm.hrl").
-include_lib("ctool/include/errors.hrl").
-include_lib("ctool/include/test/assertions.hrl").
-include_lib("ctool/include/test/performance.hrl").
-include_lib("ctool/include/test/test_utils.hrl").

-define(FAILURE_RETURN_VALUE, deliberate_failure).
-define(TIMEOUT, timer:seconds(15)).

%%%-------------------------------------------------------------------
%%% API
%%%-------------------------------------------------------------------

-export([all/0, init_per_suite/1, end_per_suite/1, init_per_testcase/2,
    end_per_testcase/2]).

-export([
    rename_file_test/1,
    rename_multiple_to_same_file/1,
    rename_dbsync_test/1,
    move_file_test/1,
    move_file_interspace_test/1,
    move_file_interprovider_test/1,
    rename_dir_test/1,
    move_dir_test/1,
    move_dir_interspace_test/1,
    move_dir_interprovider_test/1,
    attributes_retaining_test/1,
    times_update_test/1,
    moving_dir_into_itself_test/1,
    moving_dir_into_child_test/1,
    moving_dir_permutated_path_test/1,
    moving_file_onto_itself_test/1,
    reading_from_open_file_after_rename_test/1,
    redirecting_event_to_renamed_file_test/1,
    rename_file_null_storage_test/1
]).

all() ->
    ?ALL([
        rename_dbsync_test,
        rename_file_test,
        rename_multiple_to_same_file,
        move_file_test,
        move_file_interspace_test,
        % TODO VFS-12134 what about rename between supported and not space?
%%        move_file_interprovider_test,
        rename_dir_test,
        move_dir_test,
        move_dir_interspace_test,
        % TODO VFS-12134 what about rename between supported and not space?
%%        move_dir_interprovider_test,
        attributes_retaining_test,
        times_update_test,
        moving_dir_into_itself_test,
        moving_dir_into_child_test,
        moving_dir_permutated_path_test,
        moving_file_onto_itself_test,
        reading_from_open_file_after_rename_test,
        redirecting_event_to_renamed_file_test,
        rename_file_null_storage_test
    ]).

%%%===================================================================
%%% Test functions
%%%===================================================================

rename_file_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    {_, DirGuid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_file1"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_file2"))),
    {_, File3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_file3"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),

    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_file1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File1Guid), filename(1, TestDir, "/renamed_file1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/renamed_file1_target")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle3)),

    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File2Guid), filename(1, TestDir, "/renamed_file2_target"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/renamed_file2_target")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle4)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_file3_target"))),
    ?assertEqual({error, ?EISDIR}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), filename(1, TestDir, "/renamed_file3_target"))),

    %% with illegal target filename
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), {path, filename(1, TestDir, "")}, <<"path/with/slash">>)),
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), {path, filename(1, TestDir, "")}, <<".">>)),
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), {path, filename(1, TestDir, "")}, <<"..">>)),
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), {path, filename(1, TestDir, "")}, <<"path_with", 0, "null">>)),

    {ok, Children} = lfm_proxy:get_children(W, SessId, ?FILE_REF(DirGuid), 0, 10),
    ActualLs = ordsets:from_list([Name || {_, Name} <- Children]),
    ExpectedLs = ordsets:from_list([
        <<"renamed_file1_target">>,
        <<"renamed_file2_target">>,
        <<"renamed_file3_target">>,
        <<"renamed_file3">>
    ]),
    ?assertEqual(ExpectedLs, ActualLs).

rename_multiple_to_same_file(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    {ok, _} = lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "")),
    SourceDir = filename(1, TestDir, "/source"),
    {ok, SourceGuid} = lfm_proxy:mkdir(W, SessId, SourceDir),
    {ok, TargetGuid} = lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/target")),
    FileGuids = lists:map(fun(_) ->
        {ok, Guid} = lfm_proxy:create(W, SessId, filename:join(SourceDir, str_utils:rand_hex(20))),
        Guid
    end, lists:seq(1, 100)),

    TargetPath = filename(1, TestDir, "/target/shared"),
    Results = lists_utils:pmap(fun(Guid) ->
        lfm_proxy:mv(W, SessId, ?FILE_REF(Guid), TargetPath)
    end, FileGuids),
    lists:foreach(fun(Result) -> ?assertMatch({ok, _}, Result) end, Results),
    ?assertEqual({ok, []}, lfm_proxy:get_children(W, SessId, ?FILE_REF(SourceGuid), 0, 100)),
    ?assertMatch({ok, [{_, <<"shared">>}]}, lfm_proxy:get_children(W, SessId, ?FILE_REF(TargetGuid), 0, 100)).

rename_dbsync_test(Config) ->
    [W1, W2] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId1 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W1)}}, Config),
    SessId2 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W2)}}, Config),

    {_, _BaseDir} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(4, TestDir, ""))),
    {_, _NestedDir} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(4, TestDir, "/nested"))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(4, TestDir, "/renamed_file1"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W1, SessId1, ?FILE_REF(File1Guid), write)),

    ?assertEqual({ok, 5}, lfm_proxy:write(W1, Handle1, 0, <<"test1">>)),
    ?assertEqual(ok, lfm_proxy:close(W1, Handle1)),
    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(File1Guid), filename(4, TestDir, "/nested/renamed_file1_target"))),
    ?assertMatch({ok, [{_, <<"renamed_file1_target">>}]}, lfm_proxy:get_children(W2, SessId2, {path, filename(4, TestDir, "/nested")}, 0, 10), 30),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W2, SessId2, {path, filename(4, TestDir, "/nested/renamed_file1_target")}, read), 30),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W2, Handle3, 0, 10), 30),
    ?assertEqual(ok, lfm_proxy:close(W2, Handle3)).

move_file_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/target_dir"))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_file1"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_file2"))),
    {_, File3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_file3"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),


    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/target_dir/moved_file1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File1Guid), filename(1, TestDir, "/target_dir/moved_file1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/target_dir/moved_file1_target")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle3)),


    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File2Guid), filename(1, TestDir, "/target_dir/moved_file2_target"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/target_dir/moved_file2_target")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle4)),

    %% with illegal target filename
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(File2Guid), {path, filename(1, TestDir, "")}, <<"path/with/slash">>)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/target_dir/moved_file3_target"))),
    ?assertEqual({error, ?EISDIR}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), filename(1, TestDir, "/target_dir/moved_file3_target"))).

move_file_interspace_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, "/target_dir"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_file1"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_file2"))),
    {_, File3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_file3"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),


    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(2, TestDir, "/target_dir/moved_file1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File1Guid), filename(2, TestDir, "/target_dir/moved_file1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(2, TestDir, "/target_dir/moved_file1_target")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle3)),


    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File2Guid), filename(2, TestDir, "/target_dir/moved_file2_target"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(2, TestDir, "/target_dir/moved_file2_target")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle4)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, "/target_dir/moved_file3_target"))),
    ?assertEqual({error, ?EISDIR}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), filename(2, TestDir, "/target_dir/moved_file3_target"))).

move_file_interprovider_test(Config) ->
    [W1, W2] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId1 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W1)}}, Config),
    SessId2 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W2)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, "/target_dir"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, ""))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/moved_file1"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/moved_file2"))),
    {_, File3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/moved_file3"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W1, SessId1, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W1, SessId1, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W1, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W1, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W1, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W1, Handle2)),

    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W2, SessId2, filename(3, TestDir, "/target_dir/moved_file1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(File1Guid), filename(3, TestDir, "/target_dir/moved_file1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W2, SessId2, {path, filename(3, TestDir, "/target_dir/moved_file1_target")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W2, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W2, Handle3)),

    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(File2Guid), filename(3, TestDir, "/target_dir/moved_file2_target"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W2, SessId2, {path, filename(3, TestDir, "/target_dir/moved_file2_target")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W2, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W2, Handle4)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, "/target_dir/moved_file3_target"))),
    ?assertEqual({error, ?EISDIR}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(File3Guid), filename(3, TestDir, "/target_dir/moved_file3_target"))).

rename_dir_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    {_, DirGuid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    {_, Dir1Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_dir1"))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_dir1/inner_file1"))),
    {_, Dir2Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_dir2"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_dir2/inner_file2"))),
    {_, Dir3Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_dir3"))),
    {_, Dir4Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_dir4"))),
    {_, Dir5Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_dir5"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),

    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_dir1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir1Guid), filename(1, TestDir, "/renamed_dir1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/renamed_dir1_target/inner_file1")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle3)),


    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir2Guid), filename(1, TestDir, "/renamed_dir2_target"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/renamed_dir2_target/inner_file2")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle4)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_dir3_target"))),
    ?assertEqual({error, ?ENOTDIR}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir3Guid), filename(1, TestDir, "/renamed_dir3_target"))),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/renamed_dir4_target"))),
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/renamed_dir4_target/some_file"))),
    ?assertEqual({error, ?ENOTEMPTY}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir4Guid), filename(1, TestDir, "/renamed_dir4_target"))),

    %% with illegal target filename
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir5Guid), {path, filename(1, TestDir, "")}, <<"path/with/slash">>)),
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir5Guid), {path, filename(1, TestDir, "")}, <<".">>)),
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir5Guid), {path, filename(1, TestDir, "")}, <<"..">>)),
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir5Guid), {path, filename(1, TestDir, "")}, <<"path_with", 0, "null">>)),

    {ok, Children} = lfm_proxy:get_children(W, SessId, ?FILE_REF(DirGuid), 0, 10),
    ActualLs = ordsets:from_list([Name || {_, Name} <- Children]),
    ExpectedLs = ordsets:from_list([
        <<"renamed_dir1_target">>,
        <<"renamed_dir2_target">>,
        <<"renamed_dir3_target">>,
        <<"renamed_dir4_target">>,
        <<"renamed_dir3">>,
        <<"renamed_dir4">>,
        <<"renamed_dir5">>
    ]),
    ?assertEqual(ExpectedLs, ActualLs).

move_dir_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/target_dir"))),
    {_, Dir1Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir1"))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_dir1/inner_file1"))),
    {_, Dir2Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir2"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_dir2/inner_file2"))),
    {_, Dir3Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir3"))),
    {_, Dir4Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir4"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),


    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/target_dir/moved_dir1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir1Guid), filename(1, TestDir, "/target_dir/moved_dir1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/target_dir/moved_dir1_target/inner_file1")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle3)),

    %% move directory one more time as there has been a bug which occurred in an error after 2nd move
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/target_dir/moved_dir1_target2"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir1Guid), filename(1, TestDir, "/target_dir/moved_dir1_target2"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/target_dir/moved_dir1_target2/inner_file1")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle4)),

    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir2Guid), filename(1, TestDir, "/target_dir/moved_dir2_target"))),
    {_, Handle5} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(1, TestDir, "/target_dir/moved_dir2_target/inner_file2")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W, Handle5, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle5)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/target_dir/moved_dir3_target"))),
    ?assertEqual({error, ?ENOTDIR}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir3Guid), filename(1, TestDir, "/target_dir/moved_dir3_target"))),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/target_dir/moved_dir4_target"))),
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/target_dir/moved_dir4_target/some_file"))),
    ?assertEqual({error, ?ENOTEMPTY}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir4Guid), filename(1, TestDir, "/target_dir/moved_dir4_target"))).

move_dir_interspace_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, "/target_dir"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    {_, Dir1Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir1"))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_dir1/inner_file1"))),
    {_, Dir2Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir2"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/moved_dir2/inner_file2"))),
    {_, Dir3Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir3"))),
    {_, Dir4Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/moved_dir4"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),

    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, "/target_dir/moved_dir1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir1Guid), filename(2, TestDir, "/target_dir/moved_dir1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(2, TestDir, "/target_dir/moved_dir1_target/inner_file1")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle3)),

    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir2Guid), filename(2, TestDir, "/target_dir/moved_dir2_target"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, {path, filename(2, TestDir, "/target_dir/moved_dir2_target/inner_file2")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle4)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(2, TestDir, "/target_dir/moved_dir3_target"))),
    ?assertEqual({error, ?ENOTDIR}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir3Guid), filename(2, TestDir, "/target_dir/moved_dir3_target"))),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, "/target_dir/moved_dir4_target"))),
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(2, TestDir, "/target_dir/moved_dir4_target/some_file"))),
    ?assertEqual({error, ?ENOTEMPTY}, lfm_proxy:mv(W, SessId, ?FILE_REF(Dir4Guid), filename(2, TestDir, "/target_dir/moved_dir4_target"))).

move_dir_interprovider_test(Config) ->
    [W1, W2] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId1 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W1)}}, Config),
    SessId2 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W2)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, "/target_dir"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, ""))),
    {_, Dir1Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/moved_dir1"))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/moved_dir1/inner_file1"))),
    {_, Dir2Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/moved_dir2"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/moved_dir2/inner_file2"))),
    {_, Dir3Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/moved_dir3"))),
    {_, Dir4Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/moved_dir4"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W1, SessId1, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W1, SessId1, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W1, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W1, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W1, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W1, Handle2)),

    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, "/target_dir/moved_dir1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir1Guid), filename(3, TestDir, "/target_dir/moved_dir1_target"))),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W2, SessId2, {path, filename(3, TestDir, "/target_dir/moved_dir1_target/inner_file1")}, read)),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W2, Handle3, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W2, Handle3)),

    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir2Guid), filename(3, TestDir, "/target_dir/moved_dir2_target"))),
    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W2, SessId2, {path, filename(3, TestDir, "/target_dir/moved_dir2_target/inner_file2")}, read)),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W2, Handle4, 0, 10)),
    ?assertEqual(ok, lfm_proxy:close(W2, Handle4)),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W2, SessId2, filename(3, TestDir, "/target_dir/moved_dir3_target"))),
    ?assertEqual({error, ?ENOTDIR}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir3Guid), filename(3, TestDir, "/target_dir/moved_dir3_target"))),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, "/target_dir/moved_dir4_target"))),
    ?assertMatch({ok, _}, lfm_proxy:create(W2, SessId2, filename(3, TestDir, "/target_dir/moved_dir4_target/some_file"))),
    ?assertEqual({error, ?ENOTEMPTY}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir4Guid), filename(3, TestDir, "/target_dir/moved_dir4_target"))).

attributes_retaining_test(Config) ->
    [W1, W2] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId1 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W1)}}, Config),
    SessId2 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W2)}}, Config),
    UserId = ?config({user_id, <<"user1">>}, Config),
    UserName = ?config({user_name, <<"user1">>}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(2, TestDir, ""))),
    % TODO VFS-12134 what about rename between supported and not space?
%%    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, ""))),
    {_, Dir1Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/dir1"))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/dir1/file1"))),
    {_, Dir2Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/dir2"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/dir2/file2"))),
    {_, Dir3Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/dir3"))),
    {_, File3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/dir3/file3"))),

    FileAce = #access_control_entity{
        acetype = ?allow_mask,
        aceflags = ?no_flags_mask,
        identifier = UserId,
        name = UserName,
        acemask = ?all_object_perms_mask
    },
    DirAce = #access_control_entity{
        acetype = ?allow_mask,
        aceflags = ?no_flags_mask,
        identifier = UserId,
        name = UserName,
        acemask = ?all_container_perms_mask
    },
    Mimetype = <<"text/html">>,
    TransferEncoding = <<"base64">>,
    CompletionStatus = <<"Completed">>,
    Xattrs = [
        #xattr{name = <<"xattr_name1">>, value = <<"xattr1">>},
        #xattr{name = <<"xattr_name2">>, value = <<"xattr2">>}
    ],

    PreRenameGuids = [
        {Dir1Guid, DirAce},
        {File1Guid, FileAce},
        {Dir2Guid, DirAce},
        {File2Guid, FileAce},
        {Dir3Guid, DirAce},
        {File3Guid, FileAce}
    ],

    lists:foreach(
        fun({Guid, Ace}) ->
            ?assertEqual(ok, opt_file_perms:set_acl(W1, SessId1, ?FILE_REF(Guid), [Ace])),
            ?assertEqual(ok, opt_cdmi:set_mimetype(W1, SessId1, ?FILE_REF(Guid), Mimetype)),
            ?assertEqual(ok, opt_cdmi:set_transfer_encoding(W1, SessId1, ?FILE_REF(Guid), TransferEncoding)),
            ?assertEqual(ok, opt_cdmi:set_cdmi_completion_status(W1, SessId1, ?FILE_REF(Guid), CompletionStatus)),
            lists:foreach(
                fun(Xattr) ->
                    ?assertEqual(ok, lfm_proxy:set_xattr(W1, SessId1, ?FILE_REF(Guid), Xattr))
                end, Xattrs)
        end, PreRenameGuids),

    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir1Guid), filename(1, TestDir, "/dir1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir2Guid), filename(2, TestDir, "/dir2_target"))),
    % TODO VFS-12134 what about rename between supported and not space?
%%    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir3Guid), filename(3, TestDir, "/dir3_target"))),

    PostRenamePathsAndWorkers = [
        {filename(1, TestDir, "/dir1_target"), DirAce, W1},
        {filename(1, TestDir, "/dir1_target/file1"), FileAce, W1},
        {filename(2, TestDir, "/dir2_target"), DirAce, W1},
        {filename(2, TestDir, "/dir2_target/file2"), FileAce, W1}
        % TODO VFS-12134 what about rename between supported and not space?
%%        {filename(3, TestDir, "/dir3_target"), DirAce, W2},
%%        {filename(3, TestDir, "/dir3_target/file3"), FileAce, W2}
    ],

    lists:foreach(
        fun({Path, Ace, Worker}) ->
            SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(Worker)}}, Config),
            {ok, Guid} = lfm_proxy:resolve_guid(Worker, SessId, Path),
            ?assertEqual({ok, [Ace]}, opt_file_perms:get_acl(Worker, SessId, ?FILE_REF(Guid))),
            ?assertEqual({ok, Mimetype}, opt_cdmi:get_mimetype(Worker, SessId, ?FILE_REF(Guid))),
            ?assertEqual({ok, TransferEncoding}, opt_cdmi:get_transfer_encoding(Worker, SessId, ?FILE_REF(Guid))),
            lists:foreach(
                fun(#xattr{name = XattrName} = Xattr) ->
                    ?assertEqual({ok, Xattr}, lfm_proxy:get_xattr(Worker, SessId, {path, Path}, XattrName))
                end, Xattrs)
        end, PostRenamePathsAndWorkers).

times_update_test(Config) ->
    [W1, W2] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId1 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W1)}}, Config),
    SessId2 = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W2)}}, Config),

    {_, SourceParentGuid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(2, TestDir, ""))),
    % TODO VFS-12134 what about rename between supported and not space?
%%    ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, ""))),
    {_, TargetParent1Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/target1"))),
    {_, TargetParent2Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(2, TestDir, "/target2"))),
    % TODO VFS-12134 what about rename between supported and not space?
%%    {_, TargetParent3Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W2, SessId2, filename(3, TestDir, "/target3"))),
    {_, Dir1Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/dir1"))),
    {_, InnerFile1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/dir1/inner_file1"))),
    {_, Dir2Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/dir2"))),
    {_, InnerFile2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/dir2/inner_file2"))),
    % TODO VFS-12134 what about rename between supported and not space?
%%    {_, Dir3Guid} = ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId1, filename(1, TestDir, "/dir3"))),
%%    {_, InnerFile3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId1, filename(1, TestDir, "/dir3/inner_file3"))),

    % TODO VFS-12134 what about rename between supported and not space?
%%    ParentGuids = [SourceParentGuid, TargetParent1Guid, TargetParent2Guid, TargetParent3Guid],
    ParentGuids = [SourceParentGuid, TargetParent1Guid, TargetParent2Guid],
    PreRenameDirGuids = [Dir1Guid],
    % TODO VFS-12134 what about rename between supported and not space?
%%    PreRenameBetweenSpacesDirGuids = [Dir2Guid, Dir3Guid],
    PreRenameBetweenSpacesDirGuids = [Dir2Guid],
    PreRenameInnerGuids = [InnerFile1Guid],
    % TODO VFS-12134 what about rename between supported and not space?
%%    PreRenameBetweenSpacesInnerGuids = [InnerFile2Guid, InnerFile3Guid],
    PreRenameBetweenSpacesInnerGuids = [InnerFile2Guid],

    PreRenameParentTimes = get_times(W1, SessId1, guid, ParentGuids),
    PreRenameDirTimes = get_times(W1, SessId1, guid, PreRenameDirGuids),
    PreRenameBetweenSpacesDirTimes = get_times(W1, SessId1, guid, PreRenameBetweenSpacesDirGuids),
    PreRenameInnerTimes = get_times(W1, SessId1, guid, PreRenameInnerGuids),
    PreRenameBetweenSpacesInnerTimes = get_times(W1, SessId1, guid, PreRenameBetweenSpacesInnerGuids),

    %% ensure time difference
    ct:sleep(timer:seconds(1)),

    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir1Guid), filename(1, TestDir, "/target1/dir1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir2Guid), filename(2, TestDir, "/target2/dir2_target"))),
    % TODO VFS-12134 what about rename between supported and not space?
%%    ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId1, ?FILE_REF(Dir3Guid), filename(3, TestDir, "/target3/dir3_target"))),

    PostRenameDirPaths = [
        filename(1, TestDir, "/target1/dir1_target")
    ],
    PostRenameBetweenSpacesDirPaths = [
        filename(2, TestDir, "/target2/dir2_target")
        % TODO VFS-12134 what about rename between supported and not space?
%%        filename(3, TestDir, "/target3/dir3_target")
    ],
    PostRenameInnerPaths = [
        filename(1, TestDir, "/target1/dir1_target/inner_file1")
    ],
    PostRenameBetweenSpacesInnerPaths = [
        filename(2, TestDir, "/target2/dir2_target/inner_file2")
        % TODO VFS-12134 what about rename between supported and not space?
%%        filename(3, TestDir, "/target3/dir3_target/inner_file3")
    ],

    PostRenameParentTimes = get_times(W1, SessId1, guid, ParentGuids),
    PostRenameDirTimes = get_times(W1, SessId1, path, PostRenameDirPaths),
    PostRenameBetweenSpacesDirTimes = get_times(W1, SessId1, path, PostRenameBetweenSpacesDirPaths),
    PostRenameInnerTimes = get_times(W1, SessId1, path, PostRenameInnerPaths),
    PostRenameBetweenSpacesInnerTimes = get_times(W1, SessId1, path, PostRenameBetweenSpacesInnerPaths),

    lists:foreach(
        fun({{PreATime, PreMTime, PreCTime}, {PostATime, PostMTime, PostCTime}}) ->
            ?assert(PreATime =:= PostATime),
            ?assert(PreMTime < PostMTime),
            ?assert(PreCTime < PostCTime)
        end, lists:zip(PreRenameParentTimes, PostRenameParentTimes)),

    lists:foreach(
        fun({{PreATime, PreMTime, PreCTime}, {PostATime, PostMTime, PostCTime}}) ->
            ?assert(PreATime =:= PostATime),
            ?assert(PreMTime =:= PostMTime),
            ?assert(PreCTime < PostCTime)
        end, lists:zip(PreRenameDirTimes, PostRenameDirTimes)),

    lists:foreach(
        fun({{PreATime, PreMTime, PreCTime}, {PostATime, PostMTime, PostCTime}}) ->
            ?assert(PreATime < PostATime),
            ?assert(PreMTime < PostMTime),
            ?assert(PreCTime < PostCTime)
        end, lists:zip(PreRenameBetweenSpacesDirTimes, PostRenameBetweenSpacesDirTimes)),

    lists:foreach(
        fun({{PreATime, PreMTime, PreCTime}, {PostATime, PostMTime, PostCTime}}) ->
            ?assert(PreATime =:= PostATime),
            ?assert(PreMTime =:= PostMTime),
            ?assert(PreCTime =:= PostCTime)
        end, lists:zip(PreRenameInnerTimes, PostRenameInnerTimes)),

    lists:foreach(
        fun({{PreATime, PreMTime, PreCTime}, {PostATime, PostMTime, PostCTime}}) ->
            ?assert(PreATime < PostATime),
            ?assert(PreMTime < PostMTime),
            ?assert(PreCTime < PostCTime)
        end, lists:zip(PreRenameBetweenSpacesInnerTimes, PostRenameBetweenSpacesInnerTimes)).

moving_dir_into_itself_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir"))),
    ?assertMatch({ok, [{_, <<"dir">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)),

    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, {path, filename(1, TestDir, "/dir")},
        filename(1, TestDir, "/dir/dir_target"))),

    ?assertMatch({ok, [{_, <<"dir">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)).

moving_dir_into_child_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir/dir2"))),
    ?assertMatch({ok, [{_, <<"dir">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)),

    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, {path, filename(1, TestDir, "/dir")},
        filename(1, TestDir, "/dir/dir2/dir_target"))),
    ?assertMatch({ok, [{_, <<"dir">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)),

    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, {path, filename(1, TestDir, "/dir")},
        filename(1, TestDir, "/dir/dir2"))),
    ?assertMatch({ok, [{_, <<"dir">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir/dir2/dir3"))),
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, {path, filename(1, TestDir, "/dir")},
        filename(1, TestDir, "/dir/dir2/dir3/dir_target"))),
    ?assertMatch({ok, [{_, <<"dir">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)).

moving_dir_permutated_path_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir/dir2"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir2"))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, "/dir2/dir"))),
    ?assertMatch({ok, [{_, <<"dir">>}, {_, <<"dir2">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)),

    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, {path, filename(1, TestDir, "/dir/dir2")},
        filename(1, TestDir, "/dir2/dir/dir_target"))),

    ?assertMatch({ok, [{_, <<"dir">>}, {_, <<"dir2">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)),
    ?assertMatch({ok, []},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "/dir")}, 0, 100)),
    ?assertMatch({ok, [{_, <<"dir_target">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "/dir2/dir")}, 0, 100)).

moving_file_onto_itself_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/file"))),

    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, {path, filename(1, TestDir, "/file")},
        filename(1, TestDir, "/file"))),
    ?assertMatch({ok, [{_, <<"file">>}]},
        lfm_proxy:get_children(W, SessId, {path, filename(1, TestDir, "")}, 0, 100)).

reading_from_open_file_after_rename_test(Config) ->
    [W | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(1, TestDir, ""))),
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(2, TestDir, ""))),
    % TODO VFS-12134 what about rename between supported and not space?
%%    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(3, TestDir, ""))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/file1"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/file2"))),
    {_, File3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(1, TestDir, "/file3"))),

    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),
    {_, Handle3} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File3Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle3, 0, <<"test3">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle3)),

    {_, Handle4} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), read)),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File1Guid), filename(1, TestDir, "/file1_target"))),
    ?assertEqual({ok, <<"test1">>}, lfm_proxy:read(W, Handle4, 0, 5)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle4)),

    {_, Handle5} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), read)),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File2Guid), filename(2, TestDir, "/file2_target"))),
    ?assertEqual({ok, <<"test2">>}, lfm_proxy:read(W, Handle5, 0, 5)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle5)),
%% TODO: VFS-2007
    % TODO VFS-12134 what about rename between supported and not space?
%%    {_, Handle6} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File3Guid), read)),
%%    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), filename(3, TestDir, "/file3_target"))),
%%    ?assertEqual({ok, <<"test3">>}, lfm_proxy:read(W, Handle6, 0, 5)),
%%    ?assertEqual(ok, lfm_proxy:close(W, Handle6)).
    ok.

redirecting_event_to_renamed_file_test(Config) ->
    [W1 | _] = sorted_workers(Config),
    TestDir = ?config(test_dir, Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W1)}}, Config),

    ?assertMatch({ok, _}, lfm_proxy:mkdir(W1, SessId, filename(1, TestDir, ""))),
    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W1, SessId, filename(1, TestDir, "/file1"))),
    {_, NewFile1Guid} = ?assertMatch({ok, _}, lfm_proxy:mv(W1, SessId, ?FILE_REF(File1Guid), filename(1, TestDir, "/file1_target"))),

    flush(),
    BaseEvent = #file_written_event{size = 1, file_size = 1,
        blocks = [#file_block{offset = 0, size = 1}]},
    ?assertEqual(ok, rpc:call(W1, event, emit, [BaseEvent#file_written_event{
        file_guid = File1Guid
    }, SessId])),
    {_, [#file_written_event{file_guid = Evt1Guid}]} =
        ?assertReceivedMatch({events, [#file_written_event{}]}, ?TIMEOUT),
    ?assertEqual(file_id:guid_to_uuid(NewFile1Guid), file_id:guid_to_uuid(Evt1Guid)).

rename_file_null_storage_test(Config) ->
    [W | _] = sorted_workers(Config),
    SessId = ?config({session_id, {<<"user1">>, ?GET_DOMAIN(W)}}, Config),

    {_, File1Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(5, "renamed_file1"))),
    {_, File2Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(5, "renamed_file2"))),
    {_, File3Guid} = ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(5, "renamed_file3"))),
    {_, Handle1} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File1Guid), write)),
    {_, Handle2} = ?assertMatch({ok, _}, lfm_proxy:open(W, SessId, ?FILE_REF(File2Guid), write)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle1, 0, <<"test1">>)),
    ?assertEqual({ok, 5}, lfm_proxy:write(W, Handle2, 0, <<"test2">>)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle1)),
    ?assertEqual(ok, lfm_proxy:close(W, Handle2)),

    %% with overwrite
    ?assertMatch({ok, _}, lfm_proxy:create(W, SessId, filename(5, "renamed_file1_target"))),
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File1Guid), filename(5, "renamed_file1_target"))),

    %% without overwrite
    ?assertMatch({ok, _}, lfm_proxy:mv(W, SessId, ?FILE_REF(File2Guid), filename(5, "renamed_file2_target"))),

    %% with illegal overwrite
    ?assertMatch({ok, _}, lfm_proxy:mkdir(W, SessId, filename(5, "renamed_file3_target"))),
    ?assertEqual({error, ?EISDIR}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), filename(5, "renamed_file3_target"))),

    %% with illegal target filename
    ?assertEqual({error, ?EINVAL}, lfm_proxy:mv(W, SessId, ?FILE_REF(File3Guid), {path, filename(5, "")}, <<"path/with/slash">>)).


%%%===================================================================
%%% SetUp and TearDown functions
%%%===================================================================

init_per_suite(Config) ->
    Posthook = fun(NewConfig) -> initializer:setup_storage(NewConfig) end,
    [{?ENV_UP_POSTHOOK, Posthook}, {?LOAD_MODULES, [initializer]} | Config].


end_per_suite(Config) ->
    initializer:teardown_storage(Config).

init_per_testcase(Case = redirecting_event_to_renamed_file_test, Config) ->
    Workers = ?config(op_worker_nodes, Config),
    Self = self(),
    Stm = event_stream_factory:create(#file_written_subscription{time_threshold = 1000}),
    utils:rpc_multicall(Workers, subscription, save, [#document{
        key = ?FILE_WRITTEN_SUB_ID,
        value = #subscription{
            id = ?FILE_WRITTEN_SUB_ID,
            type = #file_written_subscription{},
            stream = Stm#event_stream{
                event_handler = fun(Events, Ctx) ->
                    Self ! {events, Events},
                    apply(Stm#event_stream.event_handler, [Events, Ctx])
                end
            }
        }
    }]),
    init_per_testcase(?DEFAULT_CASE(Case), Config);

init_per_testcase(CaseName, Config) ->
    ConfigWithSessionInfo = initializer:create_test_users_and_spaces(?TEST_FILE(Config, "env_desc.json"), Config),
    NewConfig = lfm_proxy:init(ConfigWithSessionInfo),
    initializer:disable_quota_limit(NewConfig),

    CaseNameBinary = atom_to_binary(CaseName, 'utf8'),
    [{test_dir, <<CaseNameBinary/binary, "_dir">>} | NewConfig].

end_per_testcase(_CaseName, Config) ->
    initializer:unload_quota_mocks(Config),
    lfm_proxy:teardown(Config),
    initializer:clean_test_users_and_spaces_no_validate(Config).

%%%===================================================================
%%% Internal functions
%%%===================================================================

flush() ->
    receive
        _ -> flush()
    after timer:seconds(1) ->
        ok
    end.

filename(SpaceNo, TestDir, Suffix) ->
    SpaceNoBinary = integer_to_binary(SpaceNo),
    SuffixBinary = list_to_binary(Suffix),
    <<"/space_name", SpaceNoBinary/binary, "/", TestDir/binary, SuffixBinary/binary>>.

filename(SpaceNo, Name) ->
    SpaceNoBinary = integer_to_binary(SpaceNo),
    NameBinary = list_to_binary(Name),
    <<"/space_name", SpaceNoBinary/binary, "/", NameBinary/binary>>.

get_times(W, SessId, IdType, Ids) ->
    lists:map(fun(Id) ->
        FileKey = case IdType of
            guid -> ?FILE_REF(Id);
            path -> {path, Id}
        end,
        {_, Stat} = ?assertMatch({ok, _}, lfm_proxy:stat(W, SessId, FileKey)),
        #file_attr{atime = ATime, mtime = MTime, ctime = CTime} = Stat,
        {ATime, MTime, CTime}
    end, Ids).

sorted_workers(Config) ->
    [W2, W1] = ?config(op_worker_nodes, Config),
    [P1Domain | _] = [V || {K, V} <- ?config(domain_mappings, Config), K =:= p1],
    case ?GET_DOMAIN(W1) of
        P1Domain ->
            [W1, W1];
        _ ->
            [W2, W1]
    end.
