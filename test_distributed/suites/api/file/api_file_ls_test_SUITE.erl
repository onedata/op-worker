%%%-------------------------------------------------------------------
%%% @author Bartosz Walkowicz
%%% @copyright (C) 2020-2026 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% This file contains tests concerning file ls API (REST + gs).
%%% @end
%%%-------------------------------------------------------------------
-module(api_file_ls_test_SUITE).
-author("Bartosz Walkowicz").

-include("api/api_test_runner.hrl").
-include("modules/dataset/dataset.hrl").
-include("modules/fslogic/fslogic_common.hrl").
-include("modules/logical_file_manager/lfm.hrl").
-include_lib("ctool/include/graph_sync/gri.hrl").
-include_lib("ctool/include/http/codes.hrl").

-export([
    groups/0, all/0,
    init_per_suite/1, end_per_suite/1,
    init_per_group/2, end_per_group/2,
    init_per_testcase/2, end_per_testcase/2
]).

-export([
    get_dir_children_test/1,
    get_shared_dir_children_test/1,
    get_file_children_test/1,
    get_shared_file_children_test/1,
    get_user_root_dir_children_test/1,
    get_dir_children_on_provider_not_supporting_space_test/1
]).

groups() -> [
    {all_tests, [parallel], [
        get_dir_children_test,
        get_shared_dir_children_test,
        get_file_children_test,
        get_shared_file_children_test,
        get_user_root_dir_children_test,
        get_dir_children_on_provider_not_supporting_space_test
    ]}
].

all() -> [
    {group, all_tests}
].

-type files() :: [{
    FileGuid :: file_id:file_guid(),
    FileName :: file_meta:name(),
    FilePath :: file_meta:path(),
    FileAttr :: #file_attr{}
}].


-define(ATTEMPTS, 30).


%%%===================================================================
%%% List/Get children test functions
%%%===================================================================

get_dir_children_test(Config) ->
    {_DirPath, DirGuid, _ShareId, Files} = create_get_children_tests_env(normal_mode),

    {ok, DirObjectId} = file_id:guid_to_objectid(DirGuid),

    ValidateGdPublicApiCallResultFun = fun(#api_test_ctx{client = Client}, Result) ->
        case Client of
            ?NOBODY -> ?assertEqual(?ERR_UNAUTHORIZED(undefined), Result);
            _ -> ?assertEqual(?ERR_FORBIDDEN, Result)
        end
    end,

    ?assert(onenv_api_test_runner:run_tests([
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SPACE_KRK_PAR,
            scenario_templates = [
                #scenario_template{
                    name = <<"List normal dir children details using gs private api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(DirGuid, private),
                    validate_result_fun = fun(#api_test_ctx{data = Data, node = Node}, {ok, Result}) ->
                        validate_listed_files(Result, gs, undefined, Data, Files, Node)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                DirGuid, undefined, get_children_data_spec(gs, private)
            )
        },
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SPACE_KRK_PAR,
            scenario_templates = [
                #scenario_template{
                    name = <<"List normal dir using /data/ rest endpoint">>,
                    type = rest,
                    prepare_args_fun = build_get_children_prepare_rest_args_fun(DirObjectId),
                    validate_result_fun = fun(#api_test_ctx{data = Data, node = Node}, {ok, ?HTTP_200_OK, _, Response}) ->
                        validate_listed_files(Response, rest, undefined, Data, Files, Node)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                DirGuid, undefined, get_children_data_spec(rest, private)
            )
        },
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SHARES,
            scenario_templates = [
                #scenario_template{
                    name = <<"List normal dir children details using gs public api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(DirGuid, public),
                    validate_result_fun = ValidateGdPublicApiCallResultFun
                }
            ],
            data_spec = get_children_data_spec(gs, public)
        }
    ])).


get_shared_dir_children_test(Config) ->
    {_DirPath, DirGuid, ShareId, Files} = create_get_children_tests_env(share_mode),

    ShareDirGuid = file_id:guid_to_share_guid(DirGuid, ShareId),
    {ok, ShareDirObjectId} = file_id:guid_to_objectid(ShareDirGuid),

    ?assert(onenv_api_test_runner:run_tests([
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SHARES,
            scenario_templates = [
                #scenario_template{
                    name = <<"List shared dir children details using gs api with public scope">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(ShareDirGuid, public),
                    validate_result_fun = fun(#api_test_ctx{data = Data, node = Node}, {ok, Result}) ->
                        validate_listed_files(Result, gs, ShareId, Data, Files, Node)
                    end
                },
                % 'private' scope is forbidden for shares even if user would be able to
                % list children using normal guid
                #scenario_template{
                    name = <<"List shared dir children details using gs api with private scope">>,
                    type = gs_with_shared_guid_and_aspect_private,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(ShareDirGuid, private),
                    validate_result_fun = fun(_TestCaseCtx, Result) ->
                        ?assertEqual(?ERR_UNAUTHORIZED(undefined), Result)
                    end
                }
            ],
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                DirGuid, ShareId, get_children_data_spec(gs, public)
            )
        },
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SHARES,
            scenario_templates = [
                #scenario_template{
                    name = <<"List shared dir using /data/ rest endpoint">>,
                    type = {rest_with_shared_guid, file_id:guid_to_space_id(DirGuid)},
                    prepare_args_fun = build_get_children_prepare_rest_args_fun(ShareDirObjectId),
                    validate_result_fun = fun(#api_test_ctx{data = Data}, {ok, ?HTTP_200_OK, _, Response}) ->
                        validate_listed_files(Response, rest, ShareId, Data, Files, undefined)
                    end
                }
            ],
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                DirGuid, ShareId, get_children_data_spec(rest, public)
            )
        }
    ])).


%% @private
-spec create_get_children_tests_env(TestMode :: normal_mode | share_mode) ->
    {
        DirPath :: file_meta:path(),
        DirGuid :: file_id:file_guid(),
        ShareId :: undefined | od_share:id(),
        Files :: files()
    }.
create_get_children_tests_env(TestMode) ->
    [P1Node] = oct_background:get_provider_nodes(krakow),

    UserSessIdP1 = oct_background:get_user_session_id(user3, krakow),
    SpaceOwnerSessIdP1 = oct_background:get_user_session_id(user2, krakow),

    DirName = ?RANDOM_FILE_NAME(),
    DirPath = filename:join(["/", ?SPACE_KRK_PAR, DirName]),
    {ok, DirGuid} = lfm_proxy:mkdir(P1Node, UserSessIdP1, DirPath, 8#707),
    HasParentQos = api_test_utils:randomly_add_qos([P1Node], DirGuid, <<"key=value1">>, 2),

    ShareId = case TestMode of
        normal_mode ->
            undefined;
        share_mode ->
            {ok, ShId} = opt_shares:create(
                P1Node, SpaceOwnerSessIdP1, ?FILE_REF(DirGuid), <<"share">>
            ),
            ShId
    end,

    Files = lists_utils:pmap(fun(Num) ->
        {_FileType, FilePath, FileGuid, #file_attr{
            guid = FileGuid,
            name = FileName
        } = FileAttr} = api_test_utils:create_file_in_space_krk_par_with_additional_metadata(
            DirPath, HasParentQos, <<"file_or_dir_", Num>>
        ),
        {FileGuid, FileName, FilePath, FileAttr}
    end, [$0, $1, $2, $3, $4]),

    {DirPath, DirGuid, ShareId, Files}.


get_file_children_test(Config) ->
    {_FileType, FilePath, FileGuid, #file_attr{
        guid = FileGuid,
        name = FileName
    } = FileAttr} = api_test_utils:create_file_in_space_krk_par_with_additional_metadata(
        <<"/", ?SPACE_KRK_PAR/binary>>, false, <<"file">>, ?RANDOM_FILE_NAME()
    ),
    {ok, FileObjectId} = file_id:guid_to_objectid(FileGuid),

    ValidateGsPublicApiCallResultFun = fun(#api_test_ctx{client = Client}, Result) ->
        case Client of
            ?NOBODY -> ?assertEqual(?ERR_UNAUTHORIZED(undefined), Result);
            _ -> ?assertEqual(?ERR_FORBIDDEN, Result)
        end
    end,

    % Listing file result in returning this file info only - index/limit parameters are ignored.
    ?assert(onenv_api_test_runner:run_tests([
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = #client_spec{
                correct = [
                    user2,  % space owner - doesn't need any perms
                    user3,  % files owner (see fun create_file_in_space_krk_par_with_additional_metadata/1)
                    user4   % space member - any space member can see file stats (as long as he can
                            %                traverse to it) no matter perms set on this file
                ],
                unauthorized = [nobody],
                forbidden_not_in_space = [user1]
            },
            scenario_templates = [
                #scenario_template{
                    name = <<"List file details using gs private api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(FileGuid, private),
                    validate_result_fun = fun(#api_test_ctx{data = Data, node = Node}, {ok, Result}) ->
                        validate_listed_files(Result, gs, undefined, maps:without([<<"offset">>, <<"limit">>, <<"index">>], Data),
                            [{FileGuid, FileName, FilePath, FileAttr}], Node)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                FileGuid, undefined, get_children_data_spec(gs, private)
            )
        },
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = #client_spec{
                correct = [
                    user2,  % space owner - doesn't need any perms
                    user3,  % files owner (see fun create_file_in_space_krk_par_with_additional_metadata/1)
                    user4   % space member - any space member can see file stats (as long as he can
                            %                traverse to it) no matter perms set on this file
                ],
                unauthorized = [nobody],
                forbidden_not_in_space = [user1]
            },
            scenario_templates = [
                #scenario_template{
                    name = <<"List file using /data/ rest endpoint">>,
                    type = rest,
                    prepare_args_fun = build_get_children_prepare_rest_args_fun(FileObjectId),
                    validate_result_fun = fun(#api_test_ctx{data = Data, node = Node}, {ok, ?HTTP_200_OK, _, Response}) ->
                        validate_listed_files(Response, rest, undefined, maps:without([<<"offset">>, <<"limit">>, <<"index">>], Data),
                            [{FileGuid, FileName, FilePath, FileAttr}], Node)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                FileGuid, undefined, get_children_data_spec(rest, private)
            )
        },
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SHARES,
            scenario_templates = [
                #scenario_template{
                    name = <<"List file using gs public api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(FileGuid, public),
                    validate_result_fun = ValidateGsPublicApiCallResultFun
                },
                #scenario_template{
                    name = <<"List file details using gs public api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(FileGuid, public),
                    validate_result_fun = ValidateGsPublicApiCallResultFun
                }
            ],
            data_spec = get_children_data_spec(gs, public)
        }
    ])).


get_shared_file_children_test(Config) ->
    [P1Node] = oct_background:get_provider_nodes(krakow),
    [P2Node] = oct_background:get_provider_nodes(paris),
    Providers = [P1Node, P2Node],

    SpaceOwnerSessIdP1 = oct_background:get_user_session_id(user2, krakow),

    {_FileType, FilePath, FileGuid, #file_attr{
        guid = FileGuid,
        name = FileName,
        shares = Shares
    } = FileAttr} = api_test_utils:create_file_in_space_krk_par_with_additional_metadata(
        <<"/", ?SPACE_KRK_PAR/binary>>, false, <<"file">>, ?RANDOM_FILE_NAME()
    ),

    ShareId = api_test_utils:share_file_and_sync_file_attrs(
        P1Node, SpaceOwnerSessIdP1, Providers, FileGuid
    ),
    ShareFileGuid = file_id:guid_to_share_guid(FileGuid, ShareId),
    {ok, ShareFileObjectId} = file_id:guid_to_objectid(ShareFileGuid),

    FileAttr1 = FileAttr#file_attr{
        shares = [ShareId | Shares]
    },

    % Listing file result in returning this file info only - index/limit parameters are ignored.
    ?assert(onenv_api_test_runner:run_tests([
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SHARES,
            scenario_templates = [
                #scenario_template{
                    name = <<"List shared file using /data/ rest endpoint">>,
                    type = {rest_with_shared_guid, file_id:guid_to_space_id(FileGuid)},
                    prepare_args_fun = build_get_children_prepare_rest_args_fun(ShareFileObjectId),
                    validate_result_fun = fun(#api_test_ctx{data = Data}, {ok, ?HTTP_200_OK, _, Response}) ->
                        validate_listed_files(Response, rest, ShareId, maps:without([<<"offset">>, <<"limit">>, <<"index">>], Data),
                            [{FileGuid, FileName, FilePath, FileAttr1}], undefined)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                FileGuid, ShareId, get_children_data_spec(rest, public)
            )
        },
        #suite_spec{
            target_nodes = ?config(op_worker_nodes, Config),
            client_spec = ?CLIENT_SPEC_FOR_SHARES,
            scenario_templates = [
                #scenario_template{
                    name = <<"List shared file details using gs private api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(ShareFileGuid, private),
                    validate_result_fun = fun(#api_test_ctx{node = Node}, {ok, Result}) ->
                        ProviderId = opw_test_rpc:get_provider_id(Node),
                        ?assertEqual(#{
                            <<"children">> => [api_file_attr_test_utils:file_attr_to_json(ShareId, gs, ProviderId, FileAttr1)],
                            <<"isLast">> => true
                        }, Result)
                    end
                }
                % 'private' scope is forbidden for shares even if user would be able to
                % list children using normal guid
                #scenario_template{
                    name = <<"List shared file children details using gs api with private scope">>,
                    type = gs_with_shared_guid_and_aspect_private,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(ShareFileGuid, private),
                    validate_result_fun = fun(_TestCaseCtx, Result) ->
                        ?assertEqual(?ERR_UNAUTHORIZED(undefined), Result)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = api_data_spec_test_utils:add_file_id_errors_for_operations_available_in_share_mode(
                FileGuid, ShareId, get_children_data_spec(gs, public)
            )
        }
    ])).


get_user_root_dir_children_test(_Config) ->
    [P1Node] = oct_background:get_provider_nodes(krakow),
    [P2Node] = oct_background:get_provider_nodes(paris),
    Providers = [P2Node, P1Node],
    
    User4Id = oct_background:get_user_id(user4),
    User4RootDirGuid = user_root_dir:guid(User4Id),
    {ok, User4RootDirObjectId} = file_id:guid_to_objectid(User4RootDirGuid),

    % User4 spaces depend on onenv scenario (e.g. space_s3 exists only in api_tests_s3)
    % so they are fetched from Onezone. Spaces are listed sorted by name.
    {ok, User4SpaceIds} = ?assertMatch({ok, _}, ozw_test_rpc:call(
        user_logic, get_eff_spaces, [aai:root_auth(), User4Id]
    )),
    User4SpaceNamesAndIds = lists:sort([
        {oct_background:get_space_name(SpaceId), SpaceId} || SpaceId <- User4SpaceIds
    ]),

    % Space dir docs are not synchronized between providers but kept locally. Because of that
    % file attrs differs between responses from various providers and it is necessary to get attrs
    % corresponding to specific provider.
    GetSpaceInfoFun = fun({SpaceName, SpaceId}, Node) ->
        SpaceDirGuid = space_dir:guid(SpaceId),
        {SpaceDirGuid, SpaceName, <<"/", SpaceName/binary>>, get_space_dir_attrs(Node, SpaceDirGuid)}
    end,
    GetAllSpacesInfoFun = fun(Node) ->
        [GetSpaceInfoFun(SpaceNameAndId, Node) || SpaceNameAndId <- User4SpaceNamesAndIds]
    end,

    ?assert(onenv_api_test_runner:run_tests([
        #suite_spec{
            target_nodes = Providers,
            client_spec = #client_spec{
                correct = [user4],  % only specific user can list his root dir
                unauthorized = [nobody],
                forbidden_not_in_space = [user1, user2, user3]
            },
            scenario_templates = [
                #scenario_template{
                    name = <<"List user4 root dir using /data/ rest endpoint">>,
                    type = rest,
                    prepare_args_fun = build_get_children_prepare_rest_args_fun(User4RootDirObjectId),
                    validate_result_fun = fun(#api_test_ctx{node = Node, data = Data}, {ok, ?HTTP_200_OK, _, Response}) ->
                        validate_listed_files(Response, rest, undefined, Data, GetAllSpacesInfoFun(Node), Node)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = get_children_data_spec(rest, private, true)
        },
        #suite_spec{
            target_nodes = Providers,
            client_spec = #client_spec{
                correct = [user4],  % only specific user can list his root dir
                unauthorized = [nobody],
                forbidden_not_in_space = [user1, user2, user3]
            },
            scenario_templates = [
                #scenario_template{
                    name = <<"List user4 root dir children details using gs api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(User4RootDirGuid, private),
                    validate_result_fun = fun(#api_test_ctx{data = Data, node = Node}, {ok, Result}) ->
                        validate_listed_files(Result, gs, undefined, Data, GetAllSpacesInfoFun(Node), Node)
                    end
                }
            ],
            randomly_select_scenarios = true,
            data_spec = get_children_data_spec(gs, private, true)
        }
    ])).


%% @private
-spec get_space_dir_attrs(node(), file_id:file_guid()) ->
    #file_attr{}.
get_space_dir_attrs(Node, SpaceDirGuid) ->
    {ok, SpaceAttr} = ?assertMatch(
        {ok, _}, lfm_proxy:stat(Node, ?ROOT_SESS_ID, ?FILE_REF(SpaceDirGuid), ?API_FILE_ATTRS), ?ATTEMPTS
    ),
    SpaceAttr#file_attr{parent_guid = undefined}.


get_dir_children_on_provider_not_supporting_space_test(_Config) ->
    P2Id = oct_background:get_provider_id(paris),
    [P2Node] = oct_background:get_provider_nodes(paris),

    Space1Id = oct_background:get_space_id(space_krk),
    Space1Guid = space_dir:guid(Space1Id),
    {ok, Space1ObjectId} = file_id:guid_to_objectid(Space1Guid),

    ValidateRestListedFilesOnProvidersNotSupportingSpaceFun = fun(_, {ok, RespCode, _, RespBody}) ->
        ?assertEqual(
            {?HTTP_404_NOT_FOUND, ?REST_ERROR(?ERR_SPACE_NOT_SUPPORTED_BY(Space1Id, P2Id))},
            {RespCode, RespBody}
        )
    end,
    ValidateGsListedFilesOnProvidersNotSupportingSpaceFun = fun(_, Response) ->
        ?assertEqual(?ERR_SPACE_NOT_SUPPORTED_BY(Space1Id, P2Id), Response)
    end,

    ?assert(onenv_api_test_runner:run_tests([
        #suite_spec{
            target_nodes = [P2Node],
            client_spec = ?CLIENT_SPEC_FOR_SPACE_KRK,
            scenario_templates = [
                #scenario_template{
                    name = <<"List dir on provider not supporting space using /data/ rest endpoint">>,
                    type = rest,
                    prepare_args_fun = build_get_children_prepare_rest_args_fun(Space1ObjectId),
                    validate_result_fun = ValidateRestListedFilesOnProvidersNotSupportingSpaceFun
                },
                #scenario_template{
                    name = <<"List dir on provider not supporting space using gs api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(Space1Guid, private),
                    validate_result_fun = ValidateGsListedFilesOnProvidersNotSupportingSpaceFun
                },
                #scenario_template{
                    name = <<"List dir children details on provider not supporting space using gs api">>,
                    type = gs,
                    prepare_args_fun = build_get_children_attrs_prepare_gs_args_fun(Space1Guid, private),
                    validate_result_fun = ValidateGsListedFilesOnProvidersNotSupportingSpaceFun
                }
            ]
        }
    ])).


%% @private
-spec get_children_data_spec(gs | rest, public | private) -> onenv_api_test_runner:data_spec().
get_children_data_spec(Api, Scope) ->
    get_children_data_spec(Api, Scope, false).

%% @private
-spec get_children_data_spec(gs | rest, public | private, boolean()) -> onenv_api_test_runner:data_spec().
get_children_data_spec(gs, Scope, _IsSpace) ->
    CorrectValuesAttributes = case Scope of
        public -> [onedata_file:attr_name_to_json(A) || A <- ?PUBLIC_API_FILE_ATTRS];
        % do not check acl as it messes with privileges
        private -> [onedata_file:attr_name_to_json(A) || A <- ?API_FILE_ATTRS] -- [<<"acl">>]
    end,
    #data_spec{
        optional = [<<"limit">>, <<"offset">>, <<"attributes">>],
        correct_values = #{
            <<"limit">> => [1, 100],
            <<"offset">> => [1, 3, 10],
            <<"attributes">> => [CorrectValuesAttributes]
        },
        bad_values = [
            {<<"limit">>, true, ?ERR_BAD_VALUE_INTEGER(<<"limit">>)},
            {<<"limit">>, -100, ?ERR_BAD_VALUE_NOT_IN_RANGE(<<"limit">>, 1, 10000)},
            {<<"limit">>, 0, ?ERR_BAD_VALUE_NOT_IN_RANGE(<<"limit">>, 1, 10000)},
            {<<"limit">>, 10001, ?ERR_BAD_VALUE_NOT_IN_RANGE(<<"limit">>, 1, 10000)},
            {<<"offset">>, <<"abc">>, ?ERR_BAD_VALUE_INTEGER(<<"offset">>)}
        ]
    };
get_children_data_spec(rest, Scope, IsSpace) ->
    AllowedAttrs = case Scope of
        public -> ?PUBLIC_API_FILE_ATTRS;
        private -> ?API_FILE_ATTRS
    end,
    AllowedAttrsJson = [onedata_file:attr_name_to_json(A) || A <- AllowedAttrs] ++ [<<"xattr.*">>],
    % do not check acl, as it messes with privileges
    AttributesCorrectValues = lists_utils:random_sublist(AllowedAttrsJson -- [<<"acl">>, <<"xattr.*">>]),
    % do not check localReplicationRate for space dirs as it might be difficult to determine actual correct value
    FinalAttributesCorrectValues = case IsSpace of
        true -> AttributesCorrectValues -- [<<"localReplicationRate">>];
        false -> AttributesCorrectValues
    end,
    #data_spec{
        optional = [<<"limit">>, <<"attributes">>],
        correct_values = #{
            <<"limit">> => [1, 100],
            <<"attributes">> => [
                FinalAttributesCorrectValues,
                [<<"directShareIds">>, <<"posixPermissions">>, <<"parentFileId">>],
                [<<"fileId">>, <<"name">>],
                <<"ctime">>
            ]
        },
        bad_values = [
            {<<"limit">>, true, ?ERR_BAD_VALUE_INTEGER(<<"limit">>)},
            {<<"limit">>, -100, ?ERR_BAD_VALUE_NOT_IN_RANGE(<<"limit">>, 1, 10000)},
            {<<"limit">>, 0, ?ERR_BAD_VALUE_NOT_IN_RANGE(<<"limit">>, 1, 10000)},
            {<<"limit">>, 10001, ?ERR_BAD_VALUE_NOT_IN_RANGE(<<"limit">>, 1, 10000)},
            {<<"attributes">>, <<"abc">>, ?ERR_BAD_VALUE_NOT_ALLOWED(<<"attributes">>, AllowedAttrsJson)},
            {<<"attributes">>, [<<"name">>, 8], ?ERR_BAD_VALUE_NOT_ALLOWED(<<"attributes">>, AllowedAttrsJson)}
        ]
    }.


%% @private
-spec build_get_children_prepare_rest_args_fun(file_id:objectid() | file_meta:path()) ->
    onenv_api_test_runner:prepare_args_fun().
build_get_children_prepare_rest_args_fun(ValidId) ->
    fun(#api_test_ctx{data = Data0}) ->
        Data1 = utils:ensure_defined(Data0, #{}),
        {Id, Data2} = api_data_spec_test_utils:maybe_substitute_bad_id(ValidId, Data1),

        RestPath = <<"data/", Id/binary, "/children">>,
    
        % randomly pass options in body or in query string
        {FinalPath, FinalBody} = case rand:uniform(2) of
            1 ->
                % do not pass empty attributes list as it results in empty response (which is not that interesting)
                % and it also cannot be done in qs, which would result in different responses depending on what was
                % randomly selected
                Data3 = case maps:get(<<"attributes">>, Data2, []) of
                    [] -> maps:remove(<<"attributes">>, Data2);
                    _ -> Data2
                end,
                {
                    RestPath,
                    json_utils:encode(maps:with([<<"attributes">>, <<"limit">>], Data3))
                };
            2 ->
                RestPathWithAttributes = lists:foldl(fun(Attr, TmpRestPath) ->
                    http_utils:append_url_parameters(TmpRestPath, #{<<"attributes">> => Attr})
                end, RestPath, utils:ensure_list(maps:get(<<"attributes">>, Data2, []))),
                {
                    http_utils:append_url_parameters(RestPathWithAttributes, maps:with([<<"limit">>], Data2)),
                    <<>>
                }
        end,

        #rest_args{
            method = get,
            path = FinalPath,
            body = FinalBody
        }
    end.


%% @private
-spec build_get_children_attrs_prepare_gs_args_fun(file_id:file_guid(), gri:scope()) ->
    onenv_api_test_runner:prepare_args_fun().
build_get_children_attrs_prepare_gs_args_fun(FileGuid, Scope) ->
    build_prepare_gs_args_fun(FileGuid, children, Scope).


%% @private
-spec build_prepare_gs_args_fun(file_id:file_guid(), gri:aspect(), gri:scope()) ->
    onenv_api_test_runner:prepare_args_fun().
build_prepare_gs_args_fun(FileGuid, Aspect, Scope) ->
    fun(#api_test_ctx{data = Data0}) ->
        {GriId, Data1} = api_data_spec_test_utils:maybe_substitute_bad_id(FileGuid, Data0),

        #gs_args{
            operation = get,
            gri = #gri{type = op_file, id = GriId, aspect = Aspect, scope = Scope},
            data = Data1
        }
    end.


%% @private
-spec validate_listed_files(
    ListedChildren :: term(),
    Format :: rest | gs,
    ShareId :: undefined | od_share:id(),
    Params :: map(),
    AllFiles :: files(),
    Node :: node() | undefined
) ->
    ok | no_return().
validate_listed_files(ListedChildren, Format, ShareId, Params, AllFiles, Node) ->
    Limit = maps:get(<<"limit">>, Params, 1000),
    Offset = maps:get(<<"offset">>, Params, 0),
    Attributes = maps:get(<<"attributes">>, Params, []),
    ProviderId = case Node of
        undefined -> undefined;
        _ -> opw_test_rpc:get_provider_id(Node)
    end,

    ExpFiles1 = case Offset >= length(AllFiles) of
        true ->
            [];
        false ->
            lists:sublist(AllFiles, Offset + 1, Limit)
    end,

    ExpFiles2 = lists:map(fun({Guid, Name, Path, Attrs}) ->
        {file_id:guid_to_share_guid(Guid, ShareId), Name, Path, Attrs}
    end, ExpFiles1),

    % Directory listing does not look past the requested page, so a full page is
    % never reported as last, even when it ends exactly at the last child
    % (listing a regular file ignores listing options - callers drop them)
    IsLast = length(ExpFiles1) < Limit,

    ExpFiles3 = #{
        <<"children">> => lists:map(fun({Guid, Name, _Path, Attrs}) ->
            FileId = case Format of
                rest ->
                    {ok, ObjectId} = file_id:guid_to_objectid(Guid),
                    ObjectId;
                gs ->
                    Guid
            end,
            MappedChildAttrs = case Attributes of
                [] ->
                    #{
                        <<"file_id">> => FileId,
                        <<"fileId">> => FileId,
                        <<"name">> => Name
                    };
                _ ->
                    maps:with(utils:ensure_list(Attributes),
                        api_file_attr_test_utils:file_attr_to_json(ShareId, Format, ProviderId, Attrs))
            end,
            MappedChildAttrs2 = case space_dir:is_special(guid, Guid) of
                % do not check localReplicationRate for space dirs as it might be difficult to determine actual correct value
                true -> maps:remove(<<"localReplicationRate">>, MappedChildAttrs);
                false -> MappedChildAttrs
            end,
            % do not check creation time, as it is not synchronized in line 21.*
            maps:remove(<<"creationTime">>, MappedChildAttrs2)
        end, ExpFiles2),
        <<"isLast">> => IsLast
    },
    
    ?assertMatch(#{<<"children">> := _}, ListedChildren),
    ?assertEqual(length(maps:get(<<"children">>, ExpFiles3)), length(maps:get(<<"children">>, ListedChildren))),
    lists:foreach(fun({Expected, Listed}) ->
        ?assertEqual(Expected, maps:with(maps:keys(Expected), Listed))
    end, lists:zip(maps:get(<<"children">>, ExpFiles3), maps:get(<<"children">>, ListedChildren))),

    case Format of
        rest ->
            ?assertMatch(#{<<"nextPageToken">> := _}, ListedChildren);
        _ ->
             ok
    end,
    ?assertEqual(IsLast, maps:get(<<"isLast">>, ListedChildren)).


%%%===================================================================
%%% SetUp and TearDown functions
%%%===================================================================


init_per_suite(Config) ->
    opt:init_per_suite(Config, #onenv_test_config{
        onenv_scenario = "api_tests",
        envs = [{op_worker, op_worker, [{fuse_session_grace_period_seconds, 24 * 60 * 60}]}]
    }).


end_per_suite(_Config) ->
    oct_background:end_per_suite().


init_per_group(_Group, Config) ->
    time_test_utils:freeze_time(Config),
    lfm_proxy:init(Config, false).


end_per_group(_Group, Config) ->
    time_test_utils:unfreeze_time(Config),
    lfm_proxy:teardown(Config).


init_per_testcase(_Case, Config) ->
    ct:timetrap({minutes, 10}),
    Config.


end_per_testcase(_Case, _Config) ->
    ok.
