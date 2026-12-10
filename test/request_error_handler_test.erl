%%%--------------------------------------------------------------------
%%% @author Bartosz Walkowicz
%%% @copyright (C) 2026 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%--------------------------------------------------------------------
%%% @doc
%%% Unit tests of ?to_od_error, which turns the reason of a failure into
%%% the error to answer with.
%%% @end
%%%--------------------------------------------------------------------
-module(request_error_handler_test).
-author("Bartosz Walkowicz").

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").
-include("modules/logical_file_manager/lfm.hrl").


%%%===================================================================
%%% Tests
%%%===================================================================


posix_code_is_a_posix_error_test() ->
    lists:foreach(fun(Reason) ->
        ?assertMatch(?ERR_POSIX(?EACCES), ?to_od_error(Reason))
    end, [?EACCES, {error, ?EACCES}, {badmatch, {error, ?EACCES}}]).


known_error_passes_as_it_is_test() ->
    Forbidden = ?ERR_FORBIDDEN(?err_ctx()),
    ?assertEqual(Forbidden, ?to_od_error(Forbidden)),
    ?assertEqual(?ERROR_TIMEOUT, ?to_od_error(?ERROR_TIMEOUT)).


other_reason_is_an_internal_server_error_test() ->
    % ?ERR_POSIX encodes only a POSIX code: any other reason would crash the answer
    lists:foreach(fun(Reason) ->
        Error = ?to_od_error(Reason),
        ?assertMatch(?ERR_INTERNAL_SERVER_ERROR(_), Error),
        ?assertMatch(#{<<"id">> := <<"internalServerError">>}, errors:to_json(Error))
    end, [{error, not_an_errno}, ok]).


context_names_where_the_error_is_raised_test() ->
    lists:foreach(fun(Reason) ->
        {error, #od_error{ctx = #od_error_ctx{module = Module}}} = ?to_od_error(Reason),
        ?assertEqual(atom_to_binary(?MODULE), Module)
    end, [?EACCES, not_an_errno]).


-endif.
