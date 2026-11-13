%%%-------------------------------------------------------------------
%%% @author Bartosz Walkowicz
%%% @copyright (C) 2019-2021 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% Common definitions and macros for logical file manager, and ?to_od_error,
%%% which reads a failure's reason as an error wherever it is raised.
%%% @end
%%%-------------------------------------------------------------------
-ifndef(LFM_HRL).
-define(LFM_HRL, 1).

-include_lib("ctool/include/errors.hrl").
-include_lib("ctool/include/logging.hrl").

-define(lfm_check(__FunctionCall), lfm:check_result(__FunctionCall)).

% The error that a reason stands for: a known error as it is, a POSIX code as
% ?ERR_POSIX, anything else as an internal server error, logged. The context
% and the log line are built where the macro stands, which is where the error
% is raised.
-define(to_od_error(__Reason), ((fun(ToOdErrorReason) ->
    case request_error_handler:infer_error(?err_ctx(), ToOdErrorReason) of
        {true, ToOdErrorInferred} ->
            ToOdErrorInferred;
        false ->
            ?report_internal_server_error(?autoformat_with_msg("Unexpected error", [ToOdErrorReason]))
    end
end)(__Reason))).

-record(file_ref, {
    guid :: file_id:file_guid(),
    % Indicates whether the operation should be performed on the symlink itself
    % or on the target file that it points to (in case of symlink guid):
    % 1) `false` - operation should be performed on the symlink itself.
    % 2) `true` - operation should be performed on the target file the symlink points to.
    % 3) `default` - depending on operation the symlink will be resolved (e.g. 'open',
    %                'create', etc.) or not (e.g. 'unlink').
    %                This simulates default UNIX behaviour.
    follow_symlink = default :: false | true | default
}).

-define(FILE_REF(__GUID), #file_ref{guid = __GUID}).
-define(FILE_REF(__GUID, __FOLLOW_SYMLINK), #file_ref{
    guid = __GUID,
    follow_symlink = __FOLLOW_SYMLINK
}).

-define(DEFAULT_ON_THE_FLY_SYNC_PRIORITY, op_worker:get_env(default_on_the_fly_sync_priority, 32)).

-endif.
