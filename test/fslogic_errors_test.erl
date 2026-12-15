%%%--------------------------------------------------------------------
%%% @author Bartosz Walkowicz
%%% @copyright (C) 2026 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%--------------------------------------------------------------------
%%% @doc
%%% Unit tests of the POSIX codes that fslogic_errors puts into a clproto
%%% status for Oneclient.
%%% @end
%%%--------------------------------------------------------------------
-module(fslogic_errors_test).
-author("Bartosz Walkowicz").

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").
-include_lib("proto/oneclient/common_messages.hrl").
-include_lib("proto/oneclient/server_messages.hrl").
-include_lib("ctool/include/errors.hrl").


%%%===================================================================
%%% Tests
%%%===================================================================


status_enum_holds_every_posix_code_test() ->
    EnumCodes = [Code || {Code, _Value} <- messages:fetch_enum_def('Status.Code'), Code /= ?OK],
    ?assertEqual(lists:sort(errors:posix_codes()), lists:sort(EnumCodes)).


every_posix_code_is_sent_in_status_test_() ->
    {setup,
        fun clproto_serializer:load_msg_defs/0,
        fun(_) -> ok end,
        [{atom_to_binary(Errno), ?_assertEqual(Errno, send_and_receive_status_of(Errno))} || Errno <- errors:posix_codes()]
    }.


%%%===================================================================
%%% Internal functions
%%%===================================================================


%% @private
send_and_receive_status_of(Errno) ->
    Status = fslogic_errors:gen_status_message({error, Errno}),
    {ok, Encoded} = clproto_serializer:serialize_server_message(#server_message{message_body = Status}, true),
    {ok, #server_message{message_body = #status{code = Code}}} =
        clproto_serializer:deserialize_server_message(Encoded, undefined),
    Code.


-endif.
