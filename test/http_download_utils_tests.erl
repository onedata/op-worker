%%%--------------------------------------------------------------------
%%% @author Lukasz Opiola
%%% @copyright (C) 2026 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%--------------------------------------------------------------------
%%% @doc
%%% Unit tests for http_download_utils module.
%%% @end
%%%--------------------------------------------------------------------
-module(http_download_utils_tests).

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").


-define(f(X), http_download_utils:ascii_filename_fallback(X)).

-define(ABORT_REASON, read_failed).
% below eunit's 5 s limit of a test, so that a process that never ends fails an assertion
-define(DOWN_TIMEOUT_MS, 1000).


ascii_filename_fallback_test_() ->
    [
        ?_assertEqual(<<"simple.txt">>,       ?f(<<"simple.txt"/utf8>>)),
        ?_assertEqual(<<"report 2024.pdf">>,  ?f(<<"report 2024.pdf"/utf8>>)),
        ?_assertEqual(<<"na__ve caf__.txt">>, ?f(<<"naïve café.txt"/utf8>>)),
        ?_assertEqual(<<"_________.txt">>,    ?f(<<"日本語.txt"/utf8>>)),
        ?_assertEqual(<<"file (copy).txt">>,  ?f(<<"file (copy).txt"/utf8>>)),
        ?_assertEqual(<<"100% done.txt">>,    ?f(<<"100% done.txt"/utf8>>)),
        ?_assertEqual(<<"r__sum__.pdf">>,     ?f(<<"résumé.pdf"/utf8>>)),
        ?_assertEqual(<<"say _hello_.txt">>,  ?f(<<"say \"hello\".txt"/utf8>>)),
        ?_assertEqual(<<"path;name.txt">>,    ?f(<<"path;name.txt"/utf8>>)),
        ?_assertEqual(<<"back_slash.txt">>,   ?f(<<"back\\slash.txt"/utf8>>)),
        ?_assertEqual(<<"">>,                 ?f(<<""/utf8>>))
    ].


abort_stream_over_http2_ends_only_the_request_process_test() ->
    {ConnPid, ConnRef, ReqPid, ReqRef} = abort_in_fake_request('HTTP/2'),

    ?assertEqual({shutdown, {download_aborted, ?ABORT_REASON}}, await_down(ReqPid, ReqRef)),
    ?assertEqual(not_caught, caught_by_request()),
    ?assert(is_process_alive(ConnPid)),

    demonitor(ConnRef, [flush]),
    exit(ConnPid, kill).


abort_stream_over_http1_kills_the_connection_test() ->
    {ConnPid, ConnRef, ReqPid, ReqRef} = abort_in_fake_request('HTTP/1.1'),

    ?assertEqual(killed, await_down(ConnPid, ConnRef)),
    ?assertEqual({shutdown, {download_aborted, ?ABORT_REASON}}, await_down(ReqPid, ReqRef)),
    ?assertEqual(not_caught, caught_by_request()).


%% @private
%% The fake request process wraps the abort in a catch-all, as the handlers do.
abort_in_fake_request(Version) ->
    TestPid = self(),
    {ConnPid, ConnRef} = spawn_monitor(fun() -> receive after infinity -> ok end end),
    {ReqPid, ReqRef} = spawn_monitor(fun() ->
        try
            http_download_utils:abort_stream(#{pid => ConnPid, version => Version}, ?ABORT_REASON)
        catch Class:Reason ->
            TestPid ! {caught, Class, Reason}
        end
    end),
    {ConnPid, ConnRef, ReqPid, ReqRef}.


%% @private
await_down(Pid, Ref) ->
    receive
        {'DOWN', Ref, process, Pid, Reason} -> Reason
    after ?DOWN_TIMEOUT_MS ->
        timeout
    end.


%% @private
caught_by_request() ->
    receive
        {caught, _, _} = Caught -> Caught
    after 0 ->
        not_caught
    end.


-endif.
