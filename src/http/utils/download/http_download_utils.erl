%%%--------------------------------------------------------------------
%%% @author Bartosz Walkowicz
%%% @copyright (C) 2023 Onedata (onedata.org)
%%% This software is released under the MIT license
%%% cited in 'LICENSE.txt'.
%%% @end
%%%--------------------------------------------------------------------
%%% @doc
%%% This module contains utils for downloading data using http and cowboy.
%%% @end
%%%--------------------------------------------------------------------
-module(http_download_utils).
-author("Bartosz Walkowicz").

-include("http/rest.hrl").
-include("http/http_download.hrl").
-include("modules/logical_file_manager/lfm.hrl").
-include_lib("ctool/include/errors.hrl").
-include_lib("ctool/include/http/headers.hrl").

%% API
-export([
    allow_onezone_as_frame_ancestor/1,
    set_file_download_headers/2,

    send_data_chunk/4,
    abort_stream/2,
    ascii_filename_fallback/1
]).


%%%===================================================================
%%% API
%%%===================================================================


-spec allow_onezone_as_frame_ancestor(cowboy_req:req()) -> cowboy_req:req().
allow_onezone_as_frame_ancestor(Req) ->
    http_cors:allow_frame_ancestors(oneprovider:get_oz_url(), Req).


-spec set_file_download_headers(cowboy_req:req(), file_meta:name()) ->
    cowboy_req:req().
set_file_download_headers(Req0, FileName) ->
    % honour preexisting CT header if set beforehand
    Req1 = case cowboy_req:resp_header(?HDR_CONTENT_TYPE, Req0, undefined) of
        undefined ->
            {Type, Subtype, _Params} = cow_mimetypes:all(FileName),
            cowboy_req:set_resp_header(?HDR_CONTENT_TYPE, [Type, "/", Subtype], Req0);
        _ ->
            Req0
    end,

    RFC5987Encoded = rfc5987:encode_filename(FileName),
    AsciiFallback = ascii_filename_fallback(FileName),
    cowboy_req:set_resp_header(
        ?HDR_CONTENT_DISPOSITION,
        [<<"attachment; filename=\"">>, AsciiFallback, <<"\"; filename*=UTF-8''">>, RFC5987Encoded],
        Req1
    ).


%%--------------------------------------------------------------------
%% @doc
%% TODO VFS-6597 - update cowboy to at least ver 2.7 to fix streaming big files
%% Cowboy uses separate process to manage socket and all messages, including
%% data, to stream are sent to that process. However because it doesn't enforce
%% any backpressure mechanism it is easy, on slow networks and fast storages,
%% to read to memory entire file while sending process doesn't keep up with
%% sending those data. To avoid this it is necessary to check message_queue_len
%% of sending process and ensure it is not larger than max allowed blocks to
%% read into memory.
%% @end
%%--------------------------------------------------------------------
-spec send_data_chunk(
    Data :: iodata(),
    cowboy_req:req(),
    MaxSentBlocksCount :: non_neg_integer(),
    RetryDelay :: time:millis()
) ->
    {NextRetryDelay :: time:millis(), cowboy_req:req()}.
send_data_chunk(Data, #{pid := ConnPid} = Req, MaxSentBlocksCount, RetryDelay) ->
    {message_queue_len, MsgQueueLen} = process_info(ConnPid, message_queue_len),

    case MsgQueueLen < MaxSentBlocksCount of
        true ->
            cowboy_req:stream_body(Data, nofin, Req),
            {max(RetryDelay div 2, ?MIN_HTTP_SEND_RETRY_DELAY), Req};
        false ->
            timer:sleep(RetryDelay),
            send_data_chunk(
                Data, Req, MaxSentBlocksCount,
                min(2 * RetryDelay, ?MAX_HTTP_SEND_RETRY_DELAY)
            )
    end.


%%--------------------------------------------------------------------
%% @doc
%% Ends a download whose response headers are already sent, so that the client
%% sees it fail. A second response is no option: cowboy crashes the whole
%% connection on it. The request process ends by an exit signal to itself,
%% which no catch-all of the handlers above can intercept. Over HTTP/2 cowboy
%% then resets this stream only. Over HTTP/1.1 it would end a chunked body
%% as if complete, so the connection is killed first.
%% @end
%%--------------------------------------------------------------------
-spec abort_stream(cowboy_req:req(), Reason :: term()) -> no_return().
abort_stream(#{pid := ConnPid} = Req, Reason) ->
    case cowboy_req:version(Req) of
        'HTTP/2' -> ok;
        _ -> exit(ConnPid, kill)
    end,
    exit(self(), {shutdown, {download_aborted, Reason}}),
    % The signal to self arrives asynchronously. This receive awaits no message:
    % it keeps the caller's code from running until the signal ends the process.
    % A request process doesn't trap exits, so the signal always ends it.
    receive after infinity -> ok end.


%%--------------------------------------------------------------------
%% @doc
%% Produces a safe ASCII fallback for the legacy filename= parameter.
%% Replaces non-ASCII and quoted-string special chars with '_'.
%% @end
%%--------------------------------------------------------------------
-spec ascii_filename_fallback(binary()) -> binary().
ascii_filename_fallback(FileName) ->
    << <<(ascii_fallback_byte(B))>> || <<B>> <= FileName >>.


%% @private
-spec ascii_fallback_byte(byte()) -> byte().
ascii_fallback_byte(B) when B >= 32, B < 127, B =/= $", B =/= $\\ -> B;
ascii_fallback_byte(_) -> $_.
