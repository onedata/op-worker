%%%-------------------------------------------------------------------
%%% @author Michał Stanisz
%%% @copyright (C) 2022 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc 
%%% Module containing utility functions concerning request errors handling
%%% in Oneprovider, and the reading of a failure's reason as an error, which
%%% ?to_od_error (lfm.hrl) does for requests, lfm and background jobs alike.
%%% @end
%%%-------------------------------------------------------------------
-module(request_error_handler).
-author("Michał Stanisz").

-include("global_definitions.hrl").
-include_lib("ctool/include/errors.hrl").
-include_lib("ctool/include/logging.hrl").

%% API
-export([handle/5]).
-export([infer_error/1, infer_error/2]).

-define(SHOULD_LOG_REQUESTS_ON_ERROR, application:get_env(
    ?CLUSTER_WORKER_APP_NAME, log_requests_on_error, false
)).

%%%===================================================================
%%% API
%%%===================================================================


-spec handle(
    Type :: atom(),
    Reason :: term(),
    stacktrace(),
    session:id(),
    Request :: term()
) ->
    errors:error().
handle(Class, Reason, Stacktrace, SessionId, RequestTerm) ->
    case infer_error(Reason) of
        {true, Error} when Class =:= throw ->
            % do not log at all when the error was thrown as execution flow control
            Error;
        {true, Error} ->
            % log on debug level when it was possible to infer the error, but it happened
            % as a result of an exception
            ?debug_exception(format_log_message(SessionId, RequestTerm), Class, Reason, Stacktrace),
            Error;
        false ->
            % the error is not an errors:error() - log a full exception with stacktrace
            ?examine_exception(format_log_message(SessionId, RequestTerm), Class, Reason, Stacktrace)
    end.


%%--------------------------------------------------------------------
%% @doc
%% As infer_error/2, with this function's place as the error's context: for
%% a catch-all that gets a reason thrown elsewhere, where the place that
%% raised it isn't known. Where it is, ?to_od_error (lfm.hrl) passes it.
%% @end
%%--------------------------------------------------------------------
-spec infer_error(term()) -> {true, errors:error()} | false.
infer_error(Reason) ->
    infer_error(?err_ctx(), Reason).


%%--------------------------------------------------------------------
%% @doc
%% Returns the error that Reason stands for, if any: a known error as it is,
%% a POSIX code as ?ERR_POSIX with ErrorCtx. ?ERR_POSIX encodes only a POSIX
%% code. The macro ?to_od_error (lfm.hrl) passes the context of the place
%% where the error is raised.
%% @end
%%--------------------------------------------------------------------
-spec infer_error(od_error:ctx(), term()) -> {true, errors:error()} | false.
infer_error(ErrorCtx, {badmatch, Error}) ->
    infer_error(ErrorCtx, Error);

infer_error(ErrorCtx, {case_clause, Error}) ->
    infer_error(ErrorCtx, Error);

infer_error(ErrorCtx, {error, Reason} = Error) ->
    case errors:is_known_error(Error) of
        true ->
            {true, Error};
        false ->
            infer_error(ErrorCtx, Reason)
    end;

infer_error(ErrorCtx, Error) ->
    case errors:is_posix_code(Error) of
        true ->
            {true, ?ERR_POSIX(ErrorCtx, Error)};
        false ->
            false
    end.


%%%===================================================================
%%% Internals
%%%===================================================================


%% @private
-spec format_log_message(session:id(), Request :: term()) -> string().
format_log_message(SessionId, RequestTerm) ->
    AutoformattedDetails = case ?SHOULD_LOG_REQUESTS_ON_ERROR of
        true ->
            Request = str_utils:format("~tp", [RequestTerm]),
            ?notice(?autoformat(SessionId, Request));
        false ->
            ?notice(?autoformat(SessionId))
    end,
    str_utils:format("Cannot process request~ts", [AutoformattedDetails]).
