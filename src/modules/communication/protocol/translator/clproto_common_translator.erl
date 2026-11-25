%%%-------------------------------------------------------------------
%%% @author Tomasz Lichon
%%% @copyright (C) 2015-2026 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%-------------------------------------------------------------------
%%% @doc
%%% Module handling translations between protobuf and internal protocol.
%%% These records are parts of other messages and are translated in the
%%% directions those messages travel.
%%% @end
%%%-------------------------------------------------------------------
-module(clproto_common_translator).
-author("Tomasz Lichon").
-author("Rafal Slota").

-include("proto/oneclient/fuse_messages.hrl").
-include_lib("clproto/include/messages.hrl").

%% API
-export([
    from_protobuf/1, to_protobuf/1
]).

%%%===================================================================
%%% API
%%%===================================================================

-spec from_protobuf(tuple()) -> tuple(); (undefined) -> undefined.
from_protobuf(#'Status'{
    code = Code,
    description = Description
}) ->
    #status{
        code = Code,
        error = status_error_from_description(Code, Description)
    };
from_protobuf(#'FileBlock'{
    offset = Offset,
    size = Size
}) ->
    #file_block{
        offset = Offset,
        size = Size
    };
from_protobuf(#'Parameter'{
    key = Key,
    value = Value
}) ->
    {Key, Value};

%% OTHER
from_protobuf(undefined) -> undefined.


-spec to_protobuf(tuple()) -> tuple(); (undefined) -> undefined.
to_protobuf(#status{
    code = Code,
    error = Error
}) ->
    {status, #'Status'{
        code = Code,
        description = status_error_to_description(Code, Error)
    }};
to_protobuf(#file_block{
    offset = Off,
    size = S
}) ->
    #'FileBlock'{
        offset = Off,
        size = S
    };
to_protobuf(#file_renamed_entry{} = Record) ->
    #'FileRenamedEntry'{
        old_uuid = Record#'file_renamed_entry'.old_guid,
        new_uuid = Record#'file_renamed_entry'.new_guid,
        new_parent_uuid = Record#'file_renamed_entry'.new_parent_guid,
        new_name = Record#'file_renamed_entry'.new_name
    };
to_protobuf(#dir{guid = UUID}) ->
    {dir, #'Dir'{uuid = UUID}};


%% OTHER
to_protobuf(undefined) -> undefined.

%%%===================================================================
%%% Internal functions
%%%===================================================================

%%--------------------------------------------------------------------
%% @private
%% @doc
%% A status with a code other than ok always carries an error as JSON:
%% the one it holds or, when it holds none, the POSIX error of its code.
%% @end
%%--------------------------------------------------------------------
-spec status_error_to_description(od_error:errno(), undefined | errors:error()) ->
    undefined | binary().
status_error_to_description(?OK, _) ->
    undefined;
status_error_to_description(Code, undefined) ->
    status_error_to_description(Code, ?ERR_POSIX(?err_ctx(), Code));
status_error_to_description(_Code, Error) ->
    json_utils:encode(errors:to_json(Error)).


%% @private
-spec status_error_from_description(od_error:errno(), undefined | binary()) ->
    undefined | errors:error().
status_error_from_description(?OK, _) ->
    undefined;
status_error_from_description(_Code, undefined) ->
    undefined;
status_error_from_description(_Code, Description) ->
    try
        errors:from_json(json_utils:decode(Description))
    catch _:_ ->
        % a peer that doesn't keep to the contract sent something else than JSON
        undefined
    end.
