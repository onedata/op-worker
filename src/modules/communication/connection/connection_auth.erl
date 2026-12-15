%%%-------------------------------------------------------------------
%%% @author Michal Wrzeszcz
%%% @copyright (C) 2018-2026 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% Client and provider authentication library.
%%% @end
%%%-------------------------------------------------------------------
-module(connection_auth).
-author("Tomasz Lichon").
-author("Michal Wrzeszcz").

-include("modules/datastore/datastore_models.hrl").
-include("proto/oneclient/server_messages.hrl").
-include("proto/common/handshake_messages.hrl").
-include_lib("ctool/include/aai/aai.hrl").
-include_lib("ctool/include/logging.hrl").
-include_lib("ctool/include/errors.hrl").

%% API
-export([handle_handshake/2, get_handshake_error_msg/1]).


%%%===================================================================
%%% API
%%%===================================================================


handle_handshake(#client_handshake_request{} = Request, IpAddress) ->
    handle_client_handshake(Request, IpAddress);
handle_handshake(#provider_handshake_request{} = Request, IpAddress) ->
    handle_provider_handshake(Request, IpAddress).


%%--------------------------------------------------------------------
%% @doc
%% Returns a server message with the handshake error details.
%% @end
%%--------------------------------------------------------------------
-spec get_handshake_error_msg(Error :: term()) -> #server_message{}.
get_handshake_error_msg(incompatible_client_version) ->
    #server_message{
        message_body = #handshake_response{
            status = 'INCOMPATIBLE_VERSION'
        }
    };
get_handshake_error_msg(invalid_token) ->
    #server_message{
        message_body = #handshake_response{
            status = 'INVALID_TOKEN'
        }
    };
get_handshake_error_msg(expired_token) ->
    #server_message{
        message_body = #handshake_response{
            status = 'TOKEN_EXPIRED'
        }
    };
get_handshake_error_msg(invalid_provider) ->
    #server_message{
        message_body = #handshake_response{
            status = 'INVALID_PROVIDER'
        }
    };
get_handshake_error_msg({badmatch, {error, Error}}) ->
    get_handshake_error_msg(Error);
get_handshake_error_msg({Code, Error, _Description}) when is_integer(Code) ->
    #server_message{
        message_body = #handshake_response{
            status = clproto_translator:handshake_error_to_protobuf(Error)
        }
    };
get_handshake_error_msg(_) ->
    #server_message{
        message_body = #handshake_response{
            status = 'INTERNAL_SERVER_ERROR'
        }
    }.


%%%===================================================================
%%% Internal functions
%%%===================================================================


%% @private
-spec handle_client_handshake(#client_handshake_request{}, inet:ip_address()) ->
    {od_user:id(), session:id()} | no_return().
handle_client_handshake(#client_handshake_request{
    nonce = Nonce,
    session_mode = SessMode,
    client_type = ClientType,
    client_options = ClientOptions,
    client_system_properties = ClientSystemProperties,
    client_tokens = #client_tokens{
        access_token = AccessToken,
        consumer_token = ConsumerToken
    }
} = Req, IpAddress) when is_binary(Nonce) ->

    assert_client_compatibility(Req, IpAddress),

    TokenCredentials = auth_manager:build_token_credentials(
        AccessToken, ConsumerToken,
        IpAddress, oneclient, allow_data_access_caveats
    ),
    case auth_manager:verify_credentials(TokenCredentials) of
        {ok, #auth{subject = ?SUB(user, UserId) = Subject}, _} ->
            {ok, SessionId} = session_manager:reuse_or_create_fuse_session(
                Nonce, Subject, SessMode, TokenCredentials, ClientType, ClientOptions, ClientSystemProperties
            ),
            {UserId, SessionId};
        ?ERR_FORBIDDEN ->
            throw(invalid_provider);
        ?ERR_TOKEN_CAVEAT_UNVERIFIED(#cv_time{}) ->
            throw(expired_token);
        ?ERR_TOKEN_REVOKED ->
            throw(expired_token);
        ?ERR_USER_NOT_SUPPORTED ->
            throw(invalid_provider);
        ?ERR_TOKEN_CAVEAT_UNVERIFIED(#cv_service{}) ->
            throw(invalid_provider);
        {error, _} = Error ->
            case tokens:deserialize(AccessToken) of
                {ok, #token{subject = Subject, id = TokenId} = Token} ->
                    ?debug("Cannot authorize subject ~w based on token (id: ~ts) "
                           "with caveats: ~tp due to ~w", [
                        Subject,
                        TokenId,
                        tokens:get_caveats(Token),
                        Error
                    ]);
                _ ->
                    ?debug("Cannot authorize user based on token ~ts due to ~w", [
                        AccessToken, Error
                    ])
            end,
            throw(invalid_token)
    end.


%% @private
-spec handle_provider_handshake(#provider_handshake_request{}, inet:ip_address()) ->
    {od_provider:id(), session:id()} | no_return().
handle_provider_handshake(#provider_handshake_request{
    provider_id = ProviderId,
    token = Token
}, IpAddress) when is_binary(ProviderId) andalso is_binary(Token) ->

    case token_logic:verify_provider_identity_token(Token) of
        {ok, ?SUB(?ONEPROVIDER, ProviderId) = Subject} ->
            {ok, SessId} = session_manager:reuse_or_create_incoming_provider_session(
                Subject
            ),
            {ProviderId, SessId};
        {ok, _} ->
            throw(invalid_provider);
        {error, _} = Error ->
            ?debug("Discarding provider connection from ~ts @ ~ts as its "
                   "identity cannot be verified: ~tp", [
                provider_logic:to_printable(ProviderId),
                inet_parse:ntoa(IpAddress), Error
            ]),
            throw(invalid_token)
    end.


%% @private
-spec assert_client_compatibility(#client_handshake_request{}, inet:ip_address()) ->
    ok | no_return().
assert_client_compatibility(#client_handshake_request{
    version = OcVersion
}, IpAddress) ->

    Resolver = compatibility:build_resolver(consistent_hashing:get_all_nodes(), oneprovider:trusted_ca_certs()),
    OpVersion = op_worker:get_release_version(),
    case compatibility:check_products_compatibility(
        Resolver, ?ONEPROVIDER, OpVersion, ?ONECLIENT, OcVersion
    ) of
        true ->
            ok;
        {false, CompatibleOcVersions} ->
            ?debug("Discarding connection from oneclient @ ~ts because of "
            "incompatible version.~n"
            "Oneclient version: ~ts~n"
            "Oneprovider version: ~ts, supports clients: ~ts", [
                inet_parse:ntoa(IpAddress),
                OcVersion,
                OpVersion, str_utils:join_binary(CompatibleOcVersions, <<", ">>)
            ]),
            throw(incompatible_client_version)
    end.
