%%%-------------------------------------------------------------------
%%% @author Bartosz Walkowicz
%%% @copyright (C) 2022 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% Module responsible for monitoring status of OpenFaaS service.
%%% If its status transitions from 'healthy' to any other status and remains
%%% as such for prolonged period of time (grace attempts), then OpenFaaS will
%%% be considered as down. This will be reported to atm workflow execution layer.
%%% @end
%%%-------------------------------------------------------------------
-module(atm_openfaas_monitor).
-author("Bartosz Walkowicz").

-behaviour(gen_server).

-include("modules/automation/atm_execution.hrl").
-include("modules/fslogic/fslogic_common.hrl").
-include_lib("ctool/include/http/codes.hrl").

%% API
-export([id/0, spec/0, start_link/0]).
-export([
    is_openfaas_healthy/0,
    assert_openfaas_healthy/0,
    get_openfaas_status/0
]).

%% gen_server callbacks
-export([
    init/1,
    handle_call/3, handle_cast/2, handle_continue/2, handle_info/2,
    terminate/2, code_change/3
]).


-type status() :: not_configured | unreachable | unhealthy | healthy.
-type running_smoothness() :: good | {awaiting_recovery, non_neg_integer()} | disrupted.

-record(state, {
    status :: status(),
    running_smoothness :: running_smoothness()
}).
-type state() :: #state{}.

-export_type([status/0]).


-define(STATUS_CHECK_INTERVAL_SECONDS, op_worker:get_env(
    openfaas_status_check_interval_seconds, 60
)).
-define(STATUS_CHECK_GRACE_ATTEMPTS(), max(0, op_worker:get_env(
    openfaas_status_check_grace_attempts, 5
))).

% how often logs appear when Openfaas is unreachable during status check
-define(OPENFAAS_UNREACHABLE_LOG_INTERVAL, 1800). % 30 minutes
-define(OPENFAAS_UNREACHABLE_LOG_THROTTLE_ID, {?MODULE, openfaas_unreachable}).

-define(REPORT_OPENFAAS_DOWN_TO_ATM_WORKFLOW_EXECUTION_LAYER,
    report_openfaas_down_to_atm_workflow_execution_layer
).
-define(REPORT_OPENFAAS_DOWN_TO_ATM_WORKFLOW_EXECUTION_RETRY_INTERVAL, op_worker:get_env(
    report_openfaas_down_to_atm_workflow_execution_layer_retry_interval, 10000
)).

-define(SERVER, {global, ?MODULE}).

% Reuse ?ATM_WARDEN_SERVICE_ID as id for openfaas monitor cache to ensure that cache
% document management happens on the same node that monitor process exists
-define(CACHE_ID, ?ATM_WARDEN_SERVICE_ID).


%%%===================================================================
%%% API
%%%===================================================================


-spec id() -> atom().
id() -> ?MODULE.


-spec spec() -> supervisor:child_spec().
spec() ->
    #{
        id => id(),
        start => {?MODULE, start_link, []},
        restart => permanent,
        shutdown => timer:seconds(10),
        type => worker,
        modules => [?MODULE]
    }.


-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link(?SERVER, ?MODULE, [], []).


-spec is_openfaas_healthy() -> boolean().
is_openfaas_healthy() ->
    case get_openfaas_status() of
        healthy -> true;
        _ -> false
    end.


-spec assert_openfaas_healthy() -> ok | no_return().
assert_openfaas_healthy() ->
    case get_openfaas_status() of
        healthy -> ok;
        DownStatus -> throw(down_status_to_error(DownStatus))
    end.


-spec get_openfaas_status() -> status().
get_openfaas_status() ->
    case atm_openfaas_status_cache:get(?CACHE_ID) of
        {ok, #document{value = #atm_openfaas_status_cache{status = Status}}} ->
            Status;
        {error, not_found} ->
            check_openfaas_status()
    end.


%%%===================================================================
%%% gen_server callbacks
%%%===================================================================


-spec init(Args :: term()) -> {ok, undefined, {continue, atom()}}.
init(_) ->
    process_flag(trap_exit, true),
    {ok, undefined, {continue, nonblocking_state_init}}.


-spec handle_call(Request :: term(), From :: {pid(), Tag :: term()}, state()) ->
    {reply, Reply :: term(), NewState :: state()}.
handle_call(Request, _From, State) ->
    ?log_bad_request(Request),
    {reply, {error, wrong_request}, State}.


-spec handle_cast(Request :: term(), state()) ->
    {noreply, NewState :: state()}.
handle_cast(Request, State) ->
    ?log_bad_request(Request),
    {noreply, State}.


-spec handle_continue(nonblocking_state_init, undefined) ->
    {noreply, NewState :: state(), non_neg_integer()}.
handle_continue(nonblocking_state_init, undefined) ->
    State = case get_openfaas_status() of
        healthy ->
            #state{status = healthy, running_smoothness = good};
        NotHealthyStatus ->
            report_openfaas_down_to_atm_workflow_execution_layer(NotHealthyStatus),
            #state{status = NotHealthyStatus, running_smoothness = disrupted}
    end,
    atm_openfaas_status_cache:save(?CACHE_ID, State#state.status),

    {noreply, State, timer:seconds(?STATUS_CHECK_INTERVAL_SECONDS)}.


-spec handle_info(Info :: term(), state()) ->
    {noreply, NewState :: state(), non_neg_integer()}.
handle_info(timeout, State = #state{status = CurrentStatus}) ->
    NewStatus = check_openfaas_status(),
    case NewStatus of
        CurrentStatus ->
            ok;
        _ ->
            atm_openfaas_status_cache:save(?CACHE_ID, NewStatus),
            log_status_change(CurrentStatus, NewStatus)
    end,

    {noreply, handle_status_update(NewStatus, State), timer:seconds(?STATUS_CHECK_INTERVAL_SECONDS)};

handle_info(?REPORT_OPENFAAS_DOWN_TO_ATM_WORKFLOW_EXECUTION_LAYER, State = #state{
    status = CurrentStatus
}) ->
    report_openfaas_down_to_atm_workflow_execution_layer(CurrentStatus),
    {noreply, State, timer:seconds(?STATUS_CHECK_INTERVAL_SECONDS)};

handle_info(Info, State) ->
    ?log_bad_request(Info),
    {noreply, State}.


-spec terminate(Reason :: (normal | shutdown | {shutdown, term()} | term()),
    state()) -> term().
terminate(_Reason, _State) ->
    ok.


-spec code_change(OldVsn :: term() | {down, term()}, state(), Extra :: term()) ->
    {ok, NewState :: state()}.
code_change(_OldVsn, State, _Extra) ->
    {ok, State}.


%%%===================================================================
%%% Internal functions
%%%===================================================================


%% @private
-spec down_status_to_error(status()) -> errors:error().
down_status_to_error(unhealthy) -> ?ERR_ATM_OPENFAAS_UNHEALTHY(?err_ctx());
down_status_to_error(unreachable) -> ?ERR_ATM_OPENFAAS_UNREACHABLE(?err_ctx());
down_status_to_error(not_configured) -> ?ERR_ATM_OPENFAAS_NOT_CONFIGURED(?err_ctx()).


%% @private
-spec check_openfaas_status() -> status().
check_openfaas_status() ->
    try
        OpenfaasConfig = atm_openfaas_config:get(),

        % /healthz is proper Openfaas endpoint defined in their swagger:
        % https://raw.githubusercontent.com/openfaas/faas/master/api-docs/swagger.yml
        Endpoint = atm_openfaas_config:get_endpoint(OpenfaasConfig, <<"/healthz">>),
        Headers = atm_openfaas_config:get_basic_auth_header(OpenfaasConfig),

        case http_client:get(Endpoint, Headers) of
            {ok, ?HTTP_200_OK, _RespHeaders, _RespBody} ->
                healthy;
            {ok, ?HTTP_500_INTERNAL_SERVER_ERROR, _RespHeaders, _RespBody} ->
                unhealthy;
            _ ->
                LogFun = fun() ->
                    ?critical("OpenFaaS service is unreachable (due to e.g. incorrect configuration)")
                end,
                utils:throttle(
                    ?OPENFAAS_UNREACHABLE_LOG_THROTTLE_ID,
                    ?OPENFAAS_UNREACHABLE_LOG_INTERVAL,
                    LogFun
                ),
                unreachable
        end
    catch throw:?ERR_ATM_OPENFAAS_NOT_CONFIGURED ->
        not_configured
    end.


%% @private
-spec log_status_change(PreviousStatus :: status(), NewStatus :: status()) -> ok.
log_status_change(PreviousStatus, healthy) ->
    % so that the next outage is logged at once, not when the interval runs out
    utils:reset_throttle_interval(?OPENFAAS_UNREACHABLE_LOG_THROTTLE_ID),
    case PreviousStatus of
        not_configured -> ?notice("OpenFaaS service is healthy (previous status: not_configured)");
        _ -> ?notice("OpenFaaS service is healthy again (previous status: ~w)", [PreviousStatus])
    end;
log_status_change(_PreviousStatus, unhealthy) ->
    ?critical("OpenFaaS service is unhealthy (its health check responds with an error)");
log_status_change(_PreviousStatus, _NewStatus) ->
    % unreachable is logged by the status check itself
    ok.


%% @private
-spec handle_status_update(NewStatus :: status(), state()) -> state().
handle_status_update(healthy, _CurrentState) ->
    #state{status = healthy, running_smoothness = good};

handle_status_update(NewNotHealthyStatus, #state{status = healthy}) ->
    handle_status_update(NewNotHealthyStatus, #state{
        status = NewNotHealthyStatus,
        running_smoothness = {awaiting_recovery, ?STATUS_CHECK_GRACE_ATTEMPTS()}
    });

handle_status_update(NewNotHealthyStatus, #state{running_smoothness = {awaiting_recovery, 0}}) ->
    report_openfaas_down_to_atm_workflow_execution_layer(NewNotHealthyStatus),
    #state{status = NewNotHealthyStatus, running_smoothness = disrupted};

handle_status_update(NewNotHealthyStatus, #state{
    running_smoothness = {awaiting_recovery, GraceAttemptsLeft}
}) ->
    #state{
        status = NewNotHealthyStatus,
        running_smoothness = {awaiting_recovery, GraceAttemptsLeft - 1}
    };

handle_status_update(NewNotHealthyStatus, State) ->
    State#state{status = NewNotHealthyStatus}.


%% @private
-spec report_openfaas_down_to_atm_workflow_execution_layer(status()) -> ok.
report_openfaas_down_to_atm_workflow_execution_layer(Status) ->
    try provider_logic:get_spaces() of
        {ok, SpaceIds} ->
            Error = down_status_to_error(Status),
            lists:foreach(fun(SpaceId) ->
                atm_workflow_execution_api:report_openfaas_down(SpaceId, Error)
            end, SpaceIds);
        ?ERR_UNREGISTERED_ONEPROVIDER ->
            schedule_openfaas_down_report_to_atm_workflow_execution_layer();
        ?ERR_NO_CONNECTION_TO_ONEZONE(_) ->
            schedule_openfaas_down_report_to_atm_workflow_execution_layer();
        Error = {error, _} ->
            ?error(
                "Unable to report OpenFaaS down to atm workflow execution layer due to: ~tp",
                [Error]
            )
    catch Type:Reason:Stacktrace ->
        ?error_stacktrace(
            "Unable to report OpenFaaS down to atm workflow execution layer due to ~w:~tp",
            [Type, Reason],
            Stacktrace
        )
    end.


%% @private
-spec schedule_openfaas_down_report_to_atm_workflow_execution_layer() -> reference().
schedule_openfaas_down_report_to_atm_workflow_execution_layer() ->
    erlang:send_after(
        ?REPORT_OPENFAAS_DOWN_TO_ATM_WORKFLOW_EXECUTION_RETRY_INTERVAL,
        self(),
        ?REPORT_OPENFAAS_DOWN_TO_ATM_WORKFLOW_EXECUTION_LAYER
    ).
