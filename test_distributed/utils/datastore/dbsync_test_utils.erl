%%%-------------------------------------------------------------------
%%% @author Michal Stanisz
%%% @copyright (C) 2026 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% Helpers that hold back the dbsync docs a provider receives for a space and
%%% replay them later, so that a test can choose the order (or the moment) in
%%% which the provider applies them. A provider is given as the list of its nodes.
%%%
%%% NOTE: this module must be added to ?LOAD_MODULES of any suite that uses it,
%%% as the mock installed by hold_space_docs/3 runs a fun defined here.
%%% @end
%%%-------------------------------------------------------------------
-module(dbsync_test_utils).
-author("Michal Stanisz").

-include("modules/datastore/datastore_models.hrl").
-include_lib("ctool/include/test/test_utils.hrl").
-include_lib("ctool/include/test/assertions.hrl").

-export([
    hold_space_docs/3,
    collect_until_all_held_and_release/4,
    replay_docs/2
]).

-type doc_matcher() :: fun((datastore:doc()) -> boolean()).

-define(HELD_DOCS_TIMEOUT, timer:seconds(60)).


%%%===================================================================
%%% API
%%%===================================================================


%%--------------------------------------------------------------------
%% @doc
%% Stops the provider from applying the dbsync docs of the space; each one is
%% sent to the calling process as {held_doc, Tag, Doc} instead.
%% @end
%%--------------------------------------------------------------------
-spec hold_space_docs([node()], od_space:id(), term()) -> ok.
hold_space_docs(ProviderNodes, SpaceId, Tag) ->
    TestPid = self(),
    ok = test_utils:mock_new(ProviderNodes, dbsync_changes, [passthrough]),
    ok = test_utils:mock_expect(ProviderNodes, dbsync_changes, apply, fun
        (#document{scope = Scope} = Doc) when Scope =:= SpaceId ->
            TestPid ! {held_doc, Tag, Doc},
            ok;
        (Doc) ->
            meck:passthrough([Doc])
    end).


%%--------------------------------------------------------------------
%% @doc
%% Collects the held docs until a doc matching each of Matchers is among them -
%% in any order, as the docs of one dbsync batch are applied in parallel - then
%% releases the provider and adds the docs held until then, collected for
%% DrainPeriodMs. Returns the docs in the order of arrival; replay them with
%% replay_docs/2.
%% @end
%%--------------------------------------------------------------------
-spec collect_until_all_held_and_release([node()], term(), [doc_matcher()], timeout()) ->
    [datastore:doc()].
collect_until_all_held_and_release(ProviderNodes, Tag, Matchers, DrainPeriodMs) ->
    HeldUntilAll = lists:foldl(fun(Matcher, Collected) ->
        case lists:any(Matcher, Collected) of
            true -> Collected;
            false -> Collected ++ collect_held_docs(Tag, Matcher, [])
        end
    end, [], Matchers),
    test_utils:mock_unload(ProviderNodes, dbsync_changes),
    HeldUntilAll ++ collect_held_docs_for(Tag, DrainPeriodMs).


%%--------------------------------------------------------------------
%% @doc
%% Must be called only after collect_until_all_held_and_release/4 (replaying
%% while the mock is installed would just hold the docs again).
%% @end
%%--------------------------------------------------------------------
-spec replay_docs([node()], [datastore:doc()]) -> ok.
replay_docs(ProviderNodes, Docs) ->
    Node = lists_utils:random_element(ProviderNodes),
    lists:foreach(fun(Doc) ->
        ?assertEqual(ok, rpc:call(Node, dbsync_changes, apply, [Doc]))
    end, Docs).


%%%===================================================================
%%% Internal functions
%%%===================================================================


%% @private
-spec collect_held_docs(term(), doc_matcher(), [datastore:doc()]) -> [datastore:doc()].
collect_held_docs(Tag, StopFun, CollectedReversed) ->
    receive
        {held_doc, T, Doc} when T =:= Tag ->
            case StopFun(Doc) of
                true -> lists:reverse([Doc | CollectedReversed]);
                false -> collect_held_docs(Tag, StopFun, [Doc | CollectedReversed])
            end
    after ?HELD_DOCS_TIMEOUT ->
        ct:fail("Timeout awaiting the held doc that ends the collection")
    end.


%% @private
-spec collect_held_docs_for(term(), timeout()) -> [datastore:doc()].
collect_held_docs_for(Tag, TimeoutMs) ->
    receive
        {held_doc, T, Doc} when T =:= Tag ->
            [Doc | collect_held_docs_for(Tag, TimeoutMs)]
    after TimeoutMs ->
        []
    end.
