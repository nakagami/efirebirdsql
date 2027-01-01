%%% The MIT License (MIT)
%%% Copyright (c) 2016-2022 Hajime Nakagami<nakagami@gmail.com>

-module(efirebirdsql_op).
%%% -define(DEBUG_FORMAT(X,Y), io:format(standard_error, X, Y)).
-define(DEBUG_FORMAT(X,Y), ok).

-export([op_connect/6, op_attach/2, op_detach/1, op_create/3, op_transaction/2,
    op_info_database/2,
    op_allocate_statement/1, op_prepare_statement/3, op_free_statement/2,
    op_execute/3, op_execute2/3, op_exec_immediate/2, op_ping/0, op_info_sql/2, op_fetch/2,
    op_commit_retaining/1, op_commit/1, op_rollback_retaining/1, op_rollback/1,
    op_open_blob/2, op_get_segment/1, op_create_blob2/1, op_put_segment/2, create_blob/2,
    convert_row/3, get_response/1, get_response/2, get_connect_response/1, get_fetch_response/2,
    get_sql_response/2, get_prepare_statement_response/2,
    process_dpb/2, parse_wire_crypt/1, derive_wire_crypt_keys/2]).

-include("efirebirdsql.hrl").

-define(BUFSIZE, 1024).
%% Bytes sent in each op_put_segment and asked for in each op_get_segment. Every call is
%% one network round trip, so a small value makes a large blob slow on a remote server.
%% Asking for 65535 breaks the response of Firebird 2.5.
-define(BLOB_SEGMENT_SIZE, 32000).

%% isc_login. Firebird refuses credentials in two shapes during the handshake:
%% an op_response carrying the status vector, or an op_cont_auth asking the
%% client to continue with the next plugin of its AuthServer list (the shape a
%% server configured with Srp256,Srp,Legacy_Auth takes). This driver offers a
%% single plugin per connection, so it has nothing left to try and both shapes
%% are the same refusal for the caller.
-define(ISC_LOGIN, 335544472).

-define(INFO_SQL_SELECT_DESCRIBE_VARS, [
    4,      %% isc_info_sql_select
    7,      %% isc_info_sql_describe_vars
    9,      %% isc_info_sql_sqlda_seq
    11,     %% isc_info_sql_type
    12,     %% isc_info_sql_sub_type
    13,     %% isc_info_sql_scale
    14,     %% isc_info_sql_length
    15,     %% isc_info_sql_null_ind,
    16,     %% isc_info_sql_field,
    17,     %% isc_info_sql_relation,
    18,     %% isc_info_sql_owner,
    19,     %% isc_info_sql_alias,
    8       %% isc_info_sql_describe_end
]).

pack_cnct_param(K, V) when is_list(V) ->
    lists:flatten([K, length(V), V]);
pack_cnct_param(K, V) when is_binary(V) ->
    pack_cnct_param(K, binary_to_list(V)).

%%% parameters separate per 254 bytes
pack_specific_data_cnct_param(Acc, _, _, []) ->
    lists:flatten(lists:reverse(Acc));
pack_specific_data_cnct_param(Acc, Idx, K, V) ->
    pack_specific_data_cnct_param(
        [pack_cnct_param(K, [Idx | lists:sublist(V, 1, 254)]) | Acc],
        Idx + 1,
        K,
        if length(V) > 254 -> lists:nthtail(254, V); length(V) =< 254 -> [] end).

pack_specific_data_cnct_param(K, V) ->
    pack_specific_data_cnct_param([], 0, K, V).

wire_crypt_version_param(true) ->
    pack_cnct_param(12, [2, 0, 0, 0]);     %% CNCT_wirecrypt_version
wire_crypt_version_param(false) ->
    [].

-spec uid(string(), string(), integer(), string(), boolean()) -> list().
uid(Host, User, SpecificData, AuthPlugin, WireCrypt) ->
    Data = lists:flatten([
        pack_cnct_param(9, User),                   %% CNCT_login
        pack_cnct_param(8, AuthPlugin),                 %% CNCT_plugin_name
        pack_cnct_param(10, "Srp256,Srp"),              %% CNCT_plugin_list
        pack_specific_data_cnct_param(7,
            efirebirdsql_srp:to_hex(SpecificData)), %% CNCT_specific_data
        pack_cnct_param(11,
            [if WireCrypt=:=true -> 1; WireCrypt =/= true -> 0 end, 0, 0, 0]
        ),  %% CNCT_client_crypt
        wire_crypt_version_param(WireCrypt),
        pack_cnct_param(1, User),                   %% CNCT_user
        pack_cnct_param(4, Host),                       %% CNCT_host
        pack_cnct_param(6, "")                          %% CNCT_user_verification
    ]),
    efirebirdsql_conv:list_to_xdr_bytes(Data).

convert_scale(Scale) ->
    if
    Scale < 0 -> 256 + Scale;
    Scale >= 0 -> Scale
    end.

calc_blr_item(XSqlVar) ->
    case XSqlVar#column.type of
    varying -> [37 | efirebirdsql_conv:byte2(XSqlVar#column.length)] ++ [7, 0];
    text -> [14 | efirebirdsql_conv:byte2(XSqlVar#column.length)] ++ [7, 0];
    long -> [8, convert_scale(XSqlVar#column.scale), 7, 0];
    short -> [7, convert_scale(XSqlVar#column.scale), 7, 0];
    int64 -> [16,  convert_scale(XSqlVar#column.scale), 7, 0];
    int128 -> [26,  convert_scale(XSqlVar#column.scale), 7, 0];
    quad -> [9, convert_scale(XSqlVar#column.scale), 7, 0];
    double -> [27, 7, 0];
    float -> [10, 7, 0];
    d_float -> [11, 7, 0];
    date -> [12, 7, 0];
    time -> [13, 7, 0];
    timestamp -> [35, 7, 0];
    decimal_fixed -> [26, convert_scale(XSqlVar#column.scale), 7, 0];
    decimal64 -> [24, 7, 0];
    decimal128 -> [25, 7, 0];
    time_tz -> [28, 7, 0];
    timestamp_tz -> [29, 7, 0];
    blob -> [9, 0, 7, 0];
    array -> [9, 0, 7, 0];
    boolean -> [23, 7, 0]
    end.

calc_blr_items([], Blr) ->
    Blr;
calc_blr_items(XSqlVars, Blr) ->
    [H | T] = XSqlVars,
    calc_blr_items(T, Blr ++ calc_blr_item(H)).

calc_blr(XSqlVars) ->
    L = length(XSqlVars) * 2,
    lists:flatten([[5, 2, 4, 0],
        efirebirdsql_conv:byte2(L),
        calc_blr_items(XSqlVars, []),
        [255, 76]]).

%%% create op_connect binary
-spec op_connect(string(), string(), integer(), string(), boolean(), list()) -> binary().
op_connect(Host, User, ClientPublic, AuthPlugin, WireCrypt, Database) ->
    ?DEBUG_FORMAT("op_connect -> ", []),
    %% PROTOCOL_VERSION,ArchType(Generic)=1,MinAcceptType=0,MaxAcceptType=4,Weight
    Protocols = if AuthPlugin == "Legacy_Auth" -> [
        [  0,   0,   0, 10, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 2],
        [255, 255, 128, 11, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 4],
        [255, 255, 128, 12, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 6]
    ];
        true -> [
        [  0,   0,   0, 10, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 2],
        [255, 255, 128, 11, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 4],
        [255, 255, 128, 12, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 6],
        [255, 255, 128, 13, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 8],
        [255, 255, 128, 14, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 10],
        [255, 255, 128, 15, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 12],
        [255, 255, 128, 16, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 14],
        [255, 255, 128, 17, 0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 16]
    ]
    end,
    Buf = [
        efirebirdsql_conv:byte4(op_val(op_connect)),
        efirebirdsql_conv:byte4(op_val(op_attach)),
        efirebirdsql_conv:byte4(3),  %% CONNECT_VERSION
        efirebirdsql_conv:byte4(1),  %% arch_generic,
        efirebirdsql_conv:list_to_xdr_string(Database),
        efirebirdsql_conv:byte4(length(Protocols)),
        uid(Host, User, ClientPublic, AuthPlugin, WireCrypt)],
    list_to_binary([Buf, lists:flatten(Protocols)]).

%%% create op_attach binary
op_attach(Conn, Database) ->
    ?DEBUG_FORMAT("op_attach -> ", []),
    Username = Conn#conn.user,
    Charset = efirebirdsql_charset:get_database_charset(Conn#conn.charset),
    Dpb = if
        Conn#conn.accept_version >= 13 ->
            AuthData = Conn#conn.auth_data,
            lists:flatten([
                1,                              %% isc_dpb_version = 1
                48, length(Charset), Charset,   %% isc_dpb_lc_ctype = 48
                28, length(Username), Username, %% isc_dpb_user_name 28
                84, length(AuthData), AuthData  %% isc_dpb_specific_auth_data = 84
            ]);
        Conn#conn.accept_version < 13 ->
            Password = Conn#conn.password,
            lists:flatten([
                1,                              %% isc_dpb_version = 1
                48, length(Charset), Charset,   %% isc_dpb_lc_ctype = 48
                28, length(Username), Username, %% isc_dpb_user_name 28
                29, length(Password), Password  %% isc_dpb_password = 29
            ])
        end,
    Dpb2 = case Conn#conn.timezone of
    nil ->
        Dpb;
    TimeZone ->
        lists:flatten([Dpb,
            91, length(TimeZone), TimeZone  %% isc_dpb_session_time_zone = 91
        ])
    end,
    Dpb3 = lists:flatten([Dpb2,
        process_dpb(Conn#conn.process_name, Conn#conn.process_id)]),

    list_to_binary(lists:flatten([
        efirebirdsql_conv:byte4(op_val(op_attach)),
        efirebirdsql_conv:byte4(0),
        efirebirdsql_conv:list_to_xdr_string(Database),
        efirebirdsql_conv:list_to_xdr_bytes(Dpb3)])).

%% isc_dpb_process_name (74) and isc_dpb_process_id (71) DPB items: let the client identify
%% itself in the monitoring tables (MON$ATTACHMENTS.MON$REMOTE_PROCESS / MON$REMOTE_PID).
%% Both are optional; nil yields an empty list, so by default the attach sends nothing extra
%% (no behavior change). Exported so the encoding can be unit-tested without a server round-trip.
-spec process_dpb(string() | nil, integer() | nil) -> [integer()].
process_dpb(ProcessName, ProcessId) ->
    process_name_dpb(ProcessName) ++ process_id_dpb(ProcessId).

%% isc_dpb_process_name (74) + length + name bytes.
process_name_dpb(Name) when is_list(Name), Name =/= [] ->
    [74, length(Name)] ++ Name;
process_name_dpb(_) ->
    [].

%% isc_dpb_process_id (71) + length 4 + pid as a 32-bit little-endian integer.
process_id_dpb(Pid) when is_integer(Pid) ->
    [71, 4,
     Pid band 16#FF,
     (Pid bsr 8) band 16#FF,
     (Pid bsr 16) band 16#FF,
     (Pid bsr 24) band 16#FF];
process_id_dpb(_) ->
    [].

op_detach(DbHandle) ->
    ?DEBUG_FORMAT("op_detatch -> ", []),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_detach)),
        efirebirdsql_conv:byte4(DbHandle)]).

%%% create op_connect binary
op_create(Conn, Database, PageSize) ->
    ?DEBUG_FORMAT("op_create -> ", []),
    Username = Conn#conn.user,
    Charset = efirebirdsql_charset:get_database_charset(Conn#conn.charset),
    Dpb = if
        Conn#conn.accept_version >= 13 ->
            AuthData = Conn#conn.auth_data,
            lists:flatten([
                1,
                68, length(Charset), Charset, %% isc_dpb_set_db_charset = 68
                48, length(Charset), Charset, %% isc_dpb_lc_ctype = 48
                28, length(Username), Username, %% isc_dpb_user_name 28
                63, 4, efirebirdsql_conv:byte4(3, little),  %% isc_dpb_sql_dialect = 63
                24, 4, efirebirdsql_conv:byte4(1, little),  %% isc_dpb_force_write = 24
                54, 4, efirebirdsql_conv:byte4(1, little),  %% isc_dpb_overwrite = 54
                84, length(AuthData), AuthData, %% isc_dpb_specific_auth_data = 84
                4, 4, efirebirdsql_conv:byte4(PageSize, little)   %% isc_dpb_page_size = 4
            ]);
        Conn#conn.accept_version < 13 ->
            Password = Conn#conn.password,
            lists:flatten([
                1,
                68, length(Charset), Charset,   %% isc_dpb_set_db_charset = 68
                48, length(Charset), Charset,   %% isc_dpb_lc_ctype = 48
                28, length(Username), Username, %% isc_dpb_user_name 28
                29, length(Password), Password, %% isc_dpb_password = 29
                63, 4, efirebirdsql_conv:byte4(3, little),        %% isc_dpb_sql_dialect = 63
                24, 4, efirebirdsql_conv:byte4(1, little),        %% isc_dpb_force_write = 24
                54, 4, efirebirdsql_conv:byte4(1, little),        %% isc_dpb_overwrite = 54
                4, 4, efirebirdsql_conv:byte4(PageSize, little)   %% isc_dpb_page_size = 4
            ])
        end,
    Dpb2 = case Conn#conn.timezone of
    nil ->
        Dpb;
    TimeZone ->
        lists:flatten([Dpb,
            91, length(TimeZone), TimeZone  %% isc_dpb_session_time_zone = 91
        ])
    end,
    list_to_binary(lists:flatten([
        efirebirdsql_conv:byte4(op_val(op_create)),
        efirebirdsql_conv:byte4(0),
        efirebirdsql_conv:list_to_xdr_string(Database),
        efirebirdsql_conv:list_to_xdr_bytes(Dpb2)])).

%%% database information
op_info_database(DbHandle, InfoRequest) ->
    ?DEBUG_FORMAT("op_info_database(db_handle=~p,request=~p) -> ", [DbHandle, InfoRequest]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_info_database)),
        efirebirdsql_conv:byte4(DbHandle),
        efirebirdsql_conv:byte4(0),
        efirebirdsql_conv:list_to_xdr_bytes(InfoRequest),
        efirebirdsql_conv:byte4(?BUFSIZE)]).

%%% begin transaction
op_transaction(DbHandle, Tpb) ->
    ?DEBUG_FORMAT("op_transaction(db_handle=~p) -> ", [DbHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_transaction)),
        efirebirdsql_conv:byte4(DbHandle),
        efirebirdsql_conv:list_to_xdr_bytes(Tpb)]).

%%% allocate statement
op_allocate_statement(DbHandle) ->
    ?DEBUG_FORMAT("op_allocate_statement(db_handle=~p) -> ", [DbHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_allocate_statement)),
        efirebirdsql_conv:byte4(DbHandle)]).

%%% prepare statement
op_prepare_statement(TransHandle, StmtHandle, Sql) ->
    ?DEBUG_FORMAT("op_prepare_statement(trans_handle=~p,stmt_handle=~p,~p) -> ", [TransHandle, StmtHandle, Sql]),
    DescItems = [21 | ?INFO_SQL_SELECT_DESCRIBE_VARS], %% isc_info_sql_stmt_type
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_prepare_statement)),
        efirebirdsql_conv:byte4(TransHandle),
        efirebirdsql_conv:byte4(StmtHandle),
        efirebirdsql_conv:byte4(3),
        efirebirdsql_conv:list_to_xdr_string(binary_to_list(Sql)),
        efirebirdsql_conv:list_to_xdr_bytes(DescItems),
        efirebirdsql_conv:byte4(?BUFSIZE)]).

%%% free statement
op_free_statement(StmtHandle, close) ->
    ?DEBUG_FORMAT("op_free_statement(close, stmt_handle=~p) -> ", [StmtHandle]),
    %% DSQL_close = 1
    %% DSQL_drop = 2
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_free_statement)),
        efirebirdsql_conv:byte4(StmtHandle),
        efirebirdsql_conv:byte4(1)]);
op_free_statement(StmtHandle, drop) ->
    ?DEBUG_FORMAT("op_free_statement(drop, stmt_handle=~p) -> ", [StmtHandle]),
    %% DSQL_close = 1
    %% DSQL_drop = 2
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_free_statement)),
        efirebirdsql_conv:byte4(StmtHandle),
        efirebirdsql_conv:byte4(2)]).

op_execute(Conn, Stmt, Params) ->
    TransHandle = Conn#conn.trans_handle,
    StmtHandle = Stmt#stmt.stmt_handle,
    ?DEBUG_FORMAT("op_execute(db_handle=~p,trans_handle=~p,stmt_handle=~p) -> ", [Conn#conn.db_handle, TransHandle, StmtHandle]),

    L = if
    length(Params) == 0 ->
        [
            efirebirdsql_conv:byte4(op_val(op_execute)),
            efirebirdsql_conv:byte4(StmtHandle),
            efirebirdsql_conv:byte4(TransHandle),
            efirebirdsql_conv:list_to_xdr_bytes([]),
            efirebirdsql_conv:byte4(0),
            efirebirdsql_conv:byte4(0)
        ];
    length(Params) > 0 ->
        {Blr, Value} = efirebirdsql_conv:params_to_blr(
            Conn#conn.accept_version, efirebirdsql_tz_map:timezone_id_by_name(), Params),
        [
            efirebirdsql_conv:byte4(op_val(op_execute)),
            efirebirdsql_conv:byte4(StmtHandle),
            efirebirdsql_conv:byte4(TransHandle),
            efirebirdsql_conv:list_to_xdr_bytes(Blr),
            efirebirdsql_conv:byte4(0),
            efirebirdsql_conv:byte4(1),
            Value
        ]
    end,
    if
        Conn#conn.accept_version >= 16 -> list_to_binary([L, efirebirdsql_conv:byte4(0)]);
        Conn#conn.accept_version < 16 -> list_to_binary(L)
    end.


op_execute2(Conn, Stmt, Params) ->
    TransHandle = Conn#conn.trans_handle,
    StmtHandle = Stmt#stmt.stmt_handle,
    ?DEBUG_FORMAT("op_execute2(trans_handle=~p,stmt_handle=~p -> ", [TransHandle, StmtHandle]),
    XSqlVars = Stmt#stmt.xsqlvars,

    OutputBlr = efirebirdsql_conv:list_to_xdr_bytes(calc_blr(XSqlVars)),
    L = if
    length(Params) == 0 ->
        [
           efirebirdsql_conv:byte4(op_val(op_execute2)),
            efirebirdsql_conv:byte4(StmtHandle),
            efirebirdsql_conv:byte4(TransHandle),
            efirebirdsql_conv:list_to_xdr_bytes([]),
            efirebirdsql_conv:byte4(0),
            efirebirdsql_conv:byte4(0),
            OutputBlr,
            efirebirdsql_conv:byte4(0)
        ];
    length(Params) > 0 ->
        {Blr, Value} = efirebirdsql_conv:params_to_blr(
            Conn#conn.accept_version, efirebirdsql_tz_map:timezone_id_by_name(), Params),
        [
            efirebirdsql_conv:byte4(op_val(op_execute2)),
            efirebirdsql_conv:byte4(StmtHandle),
            efirebirdsql_conv:byte4(TransHandle),
            efirebirdsql_conv:list_to_xdr_bytes(Blr),
            efirebirdsql_conv:byte4(0),
            efirebirdsql_conv:byte4(1),
            Value,
            OutputBlr,
            efirebirdsql_conv:byte4(0)
        ]
    end,
    if
        Conn#conn.accept_version >= 16 -> list_to_binary([L, efirebirdsql_conv:byte4(0)]);
        Conn#conn.accept_version < 16 -> list_to_binary(L)
    end.

op_exec_immediate(Conn, Sql) ->
    DbHandle = Conn#conn.db_handle,
    TransHandle = Conn#conn.trans_handle,
    ?DEBUG_FORMAT("op_exec_immediate(db_handle=~p,trans_handle=~p,~p) -> ", [DbHandle, TransHandle, Sql]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_exec_immediate)),
        efirebirdsql_conv:byte4(TransHandle),
        efirebirdsql_conv:byte4(DbHandle),
        efirebirdsql_conv:byte4(3),     % dialect = 3
        efirebirdsql_conv:list_to_xdr_string(binary_to_list(Sql)),
        efirebirdsql_conv:list_to_xdr_bytes([]),
        efirebirdsql_conv:byte4(?BUFSIZE)]).

op_ping() ->
    ?DEBUG_FORMAT("op_ping -> ", []),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_ping))]).

op_info_sql(StmtHandle, V) ->
    ?DEBUG_FORMAT("op_info_sql(~p,~p) -> ", [StmtHandle, V]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_info_sql)),
        efirebirdsql_conv:byte4(StmtHandle),
        efirebirdsql_conv:byte4(0),
        efirebirdsql_conv:list_to_xdr_bytes(V),
        efirebirdsql_conv:byte4(?BUFSIZE)]).

op_fetch(StmtHandle, XSqlVars) ->
    ?DEBUG_FORMAT("op_fetch(stmt_handle=~p) -> ", [StmtHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_fetch)),
        efirebirdsql_conv:byte4(StmtHandle),
        efirebirdsql_conv:list_to_xdr_bytes(calc_blr(XSqlVars)),
        efirebirdsql_conv:byte4(0),
        efirebirdsql_conv:byte4(400)]).

%%% commit
op_commit_retaining(TransHandle) ->
    ?DEBUG_FORMAT("op_commit_retaining(trans_handle=~p) -> ", [TransHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_commit_retaining)),
        efirebirdsql_conv:byte4(TransHandle)]).

op_commit(TransHandle) ->
    ?DEBUG_FORMAT("op_commit(trans_handle=~p) -> ", [TransHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_commit)),
        efirebirdsql_conv:byte4(TransHandle)]).

%%% rollback
op_rollback_retaining(TransHandle) ->
    ?DEBUG_FORMAT("op_rollback_retaining(trans_handle=~p) -> ", [TransHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_rollback_retaining)),
        efirebirdsql_conv:byte4(TransHandle)]).

op_rollback(TransHandle) ->
    ?DEBUG_FORMAT("op_rollback(trans_handle=~p) -> ", [TransHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_rollback)),
        efirebirdsql_conv:byte4(TransHandle)]).


%%% blob
op_open_blob(BlobId, TransHandle) ->
    ?DEBUG_FORMAT("op_open_blob(trans_handle=~p,blob_id~p) -> ", [TransHandle, BlobId]),
    H = list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_open_blob)),
        efirebirdsql_conv:byte4(TransHandle)]),
    <<H/binary, BlobId/binary>>.

op_open_blob2(BlobId, TransHandle) ->
    ?DEBUG_FORMAT("op_open_blob2(trans_handle=~p,blob_id~p) -> ", [TransHandle, BlobId]),
    H = list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_open_blob2)),
        efirebirdsql_conv:byte4(0),
        efirebirdsql_conv:byte4(TransHandle)]),
    <<H/binary, BlobId/binary>>.

op_get_segment(BlobHandle) ->
    ?DEBUG_FORMAT("op_get_segment(blob_handle=~p) -> ", [BlobHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_get_segment)),
        efirebirdsql_conv:byte4(BlobHandle),
        efirebirdsql_conv:byte4(?BLOB_SEGMENT_SIZE),
        efirebirdsql_conv:byte4(0)]).

op_close_blob(BlobHandle) ->
    ?DEBUG_FORMAT("op_close_blob(blob_handle=~p) -> ", [BlobHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_close_blob)),
        efirebirdsql_conv:byte4(BlobHandle)]).

op_create_blob2(TransHandle) ->
    ?DEBUG_FORMAT("op_create_blob2(trans_handle=~p) -> ", [TransHandle]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_create_blob2)),
        efirebirdsql_conv:list_to_xdr_bytes([]),    % empty BPB
        efirebirdsql_conv:byte4(TransHandle),
        efirebirdsql_conv:byte4(0),                 % blob id, assigned by the server
        efirebirdsql_conv:byte4(0)]).

op_put_segment(BlobHandle, Segment) ->
    ?DEBUG_FORMAT("op_put_segment(blob_handle=~p,length=~p) -> ", [BlobHandle, byte_size(Segment)]),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_put_segment)),
        efirebirdsql_conv:byte4(BlobHandle),
        efirebirdsql_conv:byte4(byte_size(Segment)),
        efirebirdsql_conv:list_to_xdr_bytes(binary_to_list(Segment))]).

op_cont_auth(AuthData, PluginName, PluginNameList, Keys) ->
    ?DEBUG_FORMAT("op_cont_auth -> ", []),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_cont_auth)),
        efirebirdsql_conv:list_to_xdr_string(AuthData),
        efirebirdsql_conv:list_to_xdr_string(PluginName),
        efirebirdsql_conv:list_to_xdr_string(PluginNameList),
        efirebirdsql_conv:list_to_xdr_string(Keys)]).

op_crypt(PluginName) ->
    ?DEBUG_FORMAT("op_crypt -> ", []),
    list_to_binary([
        efirebirdsql_conv:byte4(op_val(op_crypt)),
        efirebirdsql_conv:list_to_xdr_string(PluginName),
        efirebirdsql_conv:list_to_xdr_string("Symmetric")]).

%%% parse status vector
parse_status_vector_integer(Conn) ->
    {ok, <<NumArg:32>>} = efirebirdsql_socket:recv(Conn, 4),
    NumArg.

parse_status_vector_string(Conn) ->
    Len = parse_status_vector_integer(Conn),
    {ok, Bin} = efirebirdsql_socket:recv_align(Conn, Len),
    binary_to_list(Bin).

parse_status_vector_args(Conn, ErrNo, Template, Args) ->
    {ok, <<IscArg:32>>} = efirebirdsql_socket:recv(Conn, 4),
    case IscArg of
    0 ->    %% isc_arg_end
        {Conn, ErrNo, Template, Args};
    1 ->    %% isc_arg_gds
        N = parse_status_vector_integer(Conn),
        Msg = efirebirdsql_errmsgs:get_error_msg(N),
        parse_status_vector_args(Conn, N, [Msg | Template], Args);
    2 ->    %% isc_arg_string
        V = parse_status_vector_string(Conn),
        parse_status_vector_args(Conn, ErrNo, Template, [V | Args]);
    4 ->    %% isc_arg_number
        V = parse_status_vector_integer(Conn),
        parse_status_vector_args(Conn, ErrNo, Template, [integer_to_list(V) | Args]);
    5 ->    %% isc_arg_interpreted
        V = parse_status_vector_string(Conn),
        parse_status_vector_args(Conn, ErrNo, [V | Template], Args);
    19 ->   %% isc_arg_sql_state
        _V = parse_status_vector_string(Conn),
        parse_status_vector_args(Conn, ErrNo, Template, Args)
    end.

get_error_message(Conn) ->
    {_Conn, ErrNo, Msg, Arg} = parse_status_vector_args(Conn, 0, [], []),
    {ErrNo, iolist_to_binary(io_lib:format(lists:flatten(lists:reverse(Msg)), lists:reverse(Arg)))}.

%% receive and parse response
%%
%% Socket failures go through socket_error/1 for the same reason the response
%% readers do: every caller of get_response/1 in efirebirdsql_protocol (execute/4,
%% prepare_statement/2, free_statement/3, rowcount/2, commit/1, rollback/1,
%% begin_transaction/2 and the attach path) matches only {op_response, _, _} and
%% {error, ErrNo, Msg}, so the two element form matched no clause and crashed the
%% caller with case_clause instead of reporting a dead connection.
-spec get_response(conn()) ->
    {op_response, integer(), binary()} |
    {op_fetch_response, integer(), integer()} |
    {op_sql_response, integer()} |
    {error, integer(), binary()}.
get_response(Conn) ->
    case get_response(Conn, infinity) of
        {error, Reason} -> socket_error(Reason);
        Response -> Response
    end.

%% get_response/2 reads the initial op code with an explicit timeout. It is used
%% by ping/1 so a server that stopped responding yields {error, timeout} instead
%% of blocking on gen_tcp:recv forever. Everything after the op code is read with
%% the historical blocking behavior: once the peer started replying, the rest of
%% the (small) response follows immediately, so only the first read needs guarding.
-spec get_response(conn(), timeout()) ->
    {op_response, integer(), binary()} |
    {op_fetch_response, integer(), integer()} |
    {op_sql_response, integer()} |
    {error, integer(), binary()} |
    {error, term()}.
get_response(Conn, Timeout) ->
    case efirebirdsql_socket:recv(Conn, 4, Timeout) of
        {error, _Reason} = Error ->
            Error;
        {ok, <<OpCode:32>>} ->
            get_response_body(Conn, op_name(OpCode))
    end.

get_response_body(Conn, Op) ->
    ?DEBUG_FORMAT("get_response() ~p", [Op]),
    case Op of
    op_response ->
        {ok, <<Handle:32, _ObjectID:64, Len:32>>} = efirebirdsql_socket:recv(Conn, 16),
        ?DEBUG_FORMAT("=~p~n", [Handle]),
        Buf = if
            Len =/= 0 ->
                {ok, RecvBuf} = efirebirdsql_socket:recv_align(Conn, Len),
                RecvBuf;
            true ->
                <<>>
            end,
        {ErrNo, Msg} = get_error_message(Conn),
        case Msg of
        <<>> -> {Op, Handle, Buf};
        _ -> {error, ErrNo, Msg}
        end;
    op_fetch_response ->
        {ok, <<Status:32, Count:32>>} = efirebirdsql_socket:recv(Conn, 8),
        ?DEBUG_FORMAT(" status=~p,count=~p~n", [Status, Count]),
        {Op, Status, Count};
    op_sql_response ->
        {ok, <<Count:32>>} = efirebirdsql_socket:recv(Conn, 4),
        ?DEBUG_FORMAT(" count=~p~n", [Count]),
        {Op, Count};
    op_dummy ->
        ?DEBUG_FORMAT("~n", []),
        get_response(Conn);
    _ ->
        {error, 0, <<"Unknown response">>}
    end.

%% guess wirecrypt plugin

split_plugin_names([]) ->
    [[]];
split_plugin_names(List) ->
    split_plugin_names(List, []).

split_plugin_names([], Acc) ->
    [lists:reverse(Acc)];
split_plugin_names([32 | Rest], Acc) ->
    [lists:reverse(Acc) | split_plugin_names(Rest, [])];
split_plugin_names([Head | Rest], Acc) ->
    split_plugin_names(Rest, [Head | Acc]).

plugin_names(List, []) ->
    List;
plugin_names(List, Buf) ->
    [K | Rest1] = Buf,
    [Ln | Rest2] = Rest1,
    {V, Rest3} = lists:split(Ln, Rest2),
    if K =:= 1 ->
        plugin_names([V | List], Rest3);
    K =/= 1 ->
        plugin_names(List, Rest3)
    end.
plugin_names(Buf) ->
    PluginNamesList = plugin_names([], Buf),
    [PluginNames | _]  = PluginNamesList,
    split_plugin_names(PluginNames).

plugin_nonce_list(List, []) ->
    List;
plugin_nonce_list(List, Buf) ->
    [K | Rest1] = Buf,
    [Ln | Rest2] = Rest1,
    {V, Rest3} = lists:split(Ln, Rest2),
    if K =:= 3 ->
        plugin_nonce_list([V | List], Rest3);
    K =/= 3 ->
        plugin_nonce_list(List, Rest3)
    end.
plugin_nonce_list(Buf) ->
    plugin_nonce_list([], Buf).

is_nonce_prefix([], _List) -> true;
is_nonce_prefix([H1 | T1], [H2 | T2]) when H1 =:= H2 -> is_nonce_prefix(T1, T2);
is_nonce_prefix(_, _) -> false.

find_nonce(Prefix, NonceList) ->
    case lists:dropwhile(fun(List) -> not is_nonce_prefix(Prefix, List) end, NonceList) of
        [] -> nil;
        [Match | _] -> lists:nthtail(length(Prefix), Match)
    end.

truncate_nonce(nil, _Length) ->
    nil;
truncate_nonce(Nonce, Length) ->
    lists:sublist(Nonce, Length).

wire_crypt_version([], Version) ->
    Version;
wire_crypt_version([K, Len | Rest], Version) ->
    {Value, Tail} = lists:split(Len, Rest),
    NewVersion = case K of
        4 ->
            Parsed = binary:decode_unsigned(list_to_binary(lists:reverse(Value))),
            case Parsed of
                1 -> 2;
                _ -> Parsed
            end;
        _ ->
            Version
    end,
    wire_crypt_version(Tail, NewVersion).

parse_wire_crypt(Buf) ->
    AvailablePlugins = plugin_names(binary_to_list(Buf)),
    PluginNonceList = plugin_nonce_list(binary_to_list(Buf)),
    Version = wire_crypt_version(binary_to_list(Buf), 1),
    HasChaCha64Plugin = lists:member("ChaCha64", AvailablePlugins),
    HasChaChaPlugin = lists:member("ChaCha", AvailablePlugins),
    HasArc4Plugin = lists:member("Arc4", AvailablePlugins),
    if
        HasChaCha64Plugin =:= true ->
            {"ChaCha64", find_nonce("ChaCha64" ++ [0], PluginNonceList), Version};
        HasChaChaPlugin =:= true ->
            {"ChaCha",
             truncate_nonce(find_nonce("ChaCha" ++ [0], PluginNonceList), 12),
             Version};
        HasArc4Plugin =:= true ->
            {"Arc4", nil, Version};
        true ->
            {nil, nil, Version}
    end.

derive_wire_crypt_keys(SessionKey, false) ->
    {SessionKey, SessionKey};
derive_wire_crypt_keys(SessionKey, true) ->
    {crypto:hash(sha256, <<"ClientDirection", SessionKey/binary>>),
     crypto:hash(sha256, <<"ServerDirection", SessionKey/binary>>)}.

%% wire encryption

wire_crypt(Conn, EncryptPlugin, SessionKey, IV, WireCryptVersion) ->
    efirebirdsql_socket:send(Conn, op_crypt(EncryptPlugin)),
    {ReadKey, WriteKey} = derive_wire_crypt_keys(
        SessionKey, WireCryptVersion >= 2),
    C2 = case EncryptPlugin of
        "Arc4" ->
        Conn#conn{
            wire_crypt_version=WireCryptVersion,
            read_state=crypto:crypto_init(rc4, ReadKey, false),
            write_state=crypto:crypto_init(rc4, WriteKey, true)
        };
        "ChaCha" ->
        Conn#conn{
            wire_crypt_version=WireCryptVersion,
            read_state=crypto:crypto_init(
                chacha20, crypto:hash(sha256, ReadKey),
                [0, 0, 0, 0] ++ IV, false),
            write_state=crypto:crypto_init(
                chacha20, crypto:hash(sha256, WriteKey),
                [0, 0, 0, 0] ++ IV, true)
        };
        "ChaCha64" ->
        Conn#conn{
            wire_crypt_version=WireCryptVersion,
            read_state=crypto:crypto_init(
                chacha20, crypto:hash(sha256, ReadKey),
                [0, 0, 0, 0, 0, 0, 0, 0] ++ IV, false),
            write_state=crypto:crypto_init(
                chacha20, crypto:hash(sha256, WriteKey),
                [0, 0, 0, 0, 0, 0, 0, 0] ++ IV, true)
        }
    end,
    case get_response(C2) of
    {op_response, _, _} -> {ok, C2};
    {error, ErrNo, Msg} -> {error, ErrNo, Msg, C2};
    Other -> {error, 0, unexpected_response(Other), C2}
    end.

%% Describe an unexpected protocol response as data instead of raising.
-spec unexpected_response(term()) -> binary().
unexpected_response(Response) ->
    list_to_binary(io_lib:format("Unexpected response from server: ~p", [Response])).

%% The message Firebird sends for a refused login, taken from the driver's own
%% table so it reads the same whichever shape the refusal arrived in.
-spec login_error() -> {error, integer(), binary()}.
login_error() ->
    {error, ?ISC_LOGIN,
        iolist_to_binary(io_lib:format(efirebirdsql_errmsgs:get_error_msg(?ISC_LOGIN), []))}.

%% Read the answer to the client proof. op_cont_auth belongs to the handshake,
%% so it is decoded here instead of in the general response parser: the server
%% sends it to ask for the next auth plugin, and there is no next one.
recv_proof_response(Conn) ->
    case efirebirdsql_socket:recv(Conn, 4) of
    {ok, <<OpCode:32>>} ->
        case op_name(OpCode) of
        op_cont_auth -> login_error();
        Op -> get_response_body(Conn, Op)
        end;
    {error, Reason} ->
        {error, 0, atom_to_binary(Reason, latin1)}
    end.

%% A socket failure (the peer closed the connection, or a read timed out) reaches
%% the response readers as the two element {error, Reason} that get_response/2
%% documents in its spec. They only matched the three element form used for server
%% errors, so that shape fell through the case and crashed the caller with a
%% case_clause instead of surfacing as a query error. It is a normal outcome, not a
%% bug in the caller: a pool that reaps a connection while a fetch is in flight
%% produces exactly this.
%%
%% Normalizing to the three element form keeps every existing caller working
%% unchanged. isc_net_read_err (335544726) is the Firebird code for exactly this
%% condition, so the failure travels like any other server error and a caller that
%% classifies errors can tell a lost connection from a bug of its own; the reason
%% from the socket stays visible in the message.
-spec socket_error(term()) -> {error, integer(), binary()}.
socket_error(Reason) ->
    {error, 335544726,
     iolist_to_binary(io_lib:format("Error reading data from the connection. (~p)", [Reason]))}.

%% Read the status vector of an op_response error and return it as data.
-spec recv_error_response(conn()) -> {integer(), binary()}.
recv_error_response(Conn) ->
    {ok, <<_Handle:32, _ObjectID:64, _Len:32>>} = efirebirdsql_socket:recv(Conn, 16),
    get_error_message(Conn).

%% No auth data in the first response: continue the handshake. The guard accepts
%% both the empty binary and the empty list because recv/2 used to answer a zero
%% length read with [].
get_auth_data(Empty, PluginName, Conn) when Empty =:= <<>>; Empty =:= [] ->
    AuthData = efirebirdsql_srp:to_hex(Conn#conn.client_public),
    efirebirdsql_socket:send(Conn,
        op_cont_auth(AuthData, binary_to_list(PluginName), Conn#conn.auth_plugin, "")),
    {ok, <<OpCode:32>>} = efirebirdsql_socket:recv(Conn, 4),
    case op_name(OpCode) of
    op_cont_auth ->
        {ok, <<Len1:32>>} = efirebirdsql_socket:recv(Conn, 4),
        {ok, Data} = efirebirdsql_socket:recv_align(Conn, Len1),
        {ok, <<Len2:32>>} = efirebirdsql_socket:recv(Conn, 4),
        {ok, _PluginName} = efirebirdsql_socket:recv_align(Conn, Len2),
        {ok, <<Len3:32>>} = efirebirdsql_socket:recv(Conn, 4),
        {ok, _PluginList} = efirebirdsql_socket:recv_align(Conn, Len3),
        {ok, <<Len4:32>>} = efirebirdsql_socket:recv(Conn, 4),
        {ok, _Keys} = efirebirdsql_socket:recv_align(Conn, Len4),
        {ok, Data};
    op_response ->
        %% The server can refuse here instead of sending the challenge.
        {ErrNo, Msg} = recv_error_response(Conn),
        {error, ErrNo, Msg};
    Op ->
        {error, 0, unexpected_response(Op)}
    end;
get_auth_data(Data, _PluginName, _Conn) ->
    {ok, Data}.

%% receive and parse connect() response
get_connect_response(op_accept, Conn) ->
    {ok, <<_AcceptVersionMasks:24, AcceptVersion:8,
            _AcceptArchtecture:32, _AcceptType:32>>} = efirebirdsql_socket:recv(Conn, 12),
    {ok, Conn#conn{accept_version=AcceptVersion}};
get_connect_response(Op, Conn) ->
    {ok, <<_AcceptVersionMasks:24, AcceptVersion:8,
            _AcceptArchtecture:32, _AcceptType:32>>} = efirebirdsql_socket:recv(Conn, 12),
    {ok, <<Len1:32>>} = efirebirdsql_socket:recv(Conn, 4),
    {ok, Data} = efirebirdsql_socket:recv_align(Conn, Len1),
    {ok, <<Len2:32>>} = efirebirdsql_socket:recv(Conn, 4),
    {ok, PluginName} = efirebirdsql_socket:recv_align(Conn, Len2),
    {ok, <<IsAuthenticated:32>>} = efirebirdsql_socket:recv(Conn, 4),
    {ok, <<_:32>>} = efirebirdsql_socket:recv(Conn, 4),
    Authentication = if
        IsAuthenticated =:= 0 -> client_authentication(Data, PluginName, Conn);
        true -> {ok, nil, nil}
    end,
    case Authentication of
    {error, ErrNo, Msg} ->
        {error, ErrNo, Msg, Conn};
    {ok, AuthData, SessionKey} ->
        C2 = Conn#conn{accept_version=AcceptVersion, auth_data=efirebirdsql_srp:to_hex(AuthData)},
        case Op of
        op_cond_accept -> continue_authentication(C2, SessionKey);
        _ -> {ok, C2}
        end
    end.

%% Compute the client proof for the plugin the server negotiated.
-spec client_authentication(binary() | list(), binary(), conn()) ->
    {ok, binary() | nil, binary() | nil} | {error, integer(), binary()}.
client_authentication(Data, PluginName, Conn) ->
    case get_auth_data(Data, PluginName, Conn) of
    {error, ErrNo, Msg} ->
        {error, ErrNo, Msg};
    {ok, ServerAuthData} ->
        case binary_to_list(PluginName) of
        "Srp" -> srp_client_proof(ServerAuthData, Conn, sha);
        "Srp256" -> srp_client_proof(ServerAuthData, Conn, sha256);
        _ -> {ok, nil, nil}
        end
    end.

%% The challenge is the salt followed by the server public value in hex. An
%% unknown user gets no challenge at all: the server answers the first
%% op_cont_auth with an empty one, which is a refusal and not something to
%% parse.
-spec srp_client_proof(binary() | list(), conn(), atom()) ->
    {ok, binary(), binary()} | {error, integer(), binary()}.
srp_client_proof(ServerAuthData, Conn, Algo) ->
    case ServerAuthData of
    <<SaltLen:16/little-unsigned, Salt:SaltLen/binary, _KeyLen:16, Bin/binary>> when Bin =/= <<>> ->
        ServerPublic = binary_to_integer(Bin, 16),
        {AuthData, SessionKey} = efirebirdsql_srp:client_proof(
            Conn#conn.user, Conn#conn.password, Salt,
            Conn#conn.client_public, ServerPublic, Conn#conn.client_private, Algo),
        {ok, AuthData, SessionKey};
    _ ->
        login_error()
    end.

%% Send the proof and negotiate wire encryption. A rejected proof is a normal
%% protocol answer and must travel as data, not as a badmatch.
-spec continue_authentication(conn(), binary() | nil) -> {ok, conn()} | {error, integer(), binary(), conn()}.
continue_authentication(C2, SessionKey) ->
    efirebirdsql_socket:send(C2,
        op_cont_auth(C2#conn.auth_data, C2#conn.auth_plugin, C2#conn.auth_plugin, "")),
    case recv_proof_response(C2) of
    {op_response, _, Buf} ->
        {EncryptPlugin, IV, WireCryptVersion} = parse_wire_crypt(Buf),
        NegotiatedVersion = erlang:min(WireCryptVersion, 2),
        C3 = C2#conn{wire_crypt_version=NegotiatedVersion},
        case (EncryptPlugin =/= nil) and (C3#conn.wire_crypt =:= true) and (SessionKey =/= nil) of
        true -> wire_crypt(
            C3, EncryptPlugin, SessionKey, IV, NegotiatedVersion);
        false -> {ok, C3}
        end;
    {error, ErrNo, Msg} ->
        {error, ErrNo, Msg, C2};
    Other ->
        {error, 0, unexpected_response(Other), C2}
    end.

-spec get_connect_response(conn()) -> {ok, conn()} | {error, integer(), binary(), conn()}.
get_connect_response(Conn) ->
    ?DEBUG_FORMAT("get_connect_response()~n", []),
    {ok, <<OpCode:32>>} = efirebirdsql_socket:recv(Conn, 4),
    Op = op_name(OpCode),
    if
        (Op == op_accept) or (Op == op_cond_accept) or (Op == op_accept_data) ->
            get_connect_response(Op, Conn);
        Op == op_dummy ->
            get_connect_response(Conn);
        Op == op_response ->
            {ErrNo, Msg} = recv_error_response(Conn),
            {error, ErrNo, Msg, Conn};
        Op == op_reject ->
            {error, 0, <<"Connect rejected">>, Conn};
        true ->
            {error, 0, <<"Unknown connect error">>, Conn}
    end.

%% parse select items.
more_select_describe_vars(Conn, Stmt, Start) ->
    %% isc_info_sql_sqlda_start + INFO_SQL_SELECT_DESCRIBE_VARS
    V = lists:flatten([20, 2, Start rem 256, Start div 256, ?INFO_SQL_SELECT_DESCRIBE_VARS]),
    efirebirdsql_socket:send(Conn, op_info_sql(Stmt#stmt.stmt_handle, V)),
    {op_response, _, Buf} = get_response(Conn),
    <<_:8/binary, DescVars/binary>> = Buf,
    DescVars.

parse_select_item_elem_binary(DescVars) ->
    <<L:16/little, V:L/binary, Rest/binary>> = DescVars,
    {V, Rest}.

parse_select_item_elem_int(DescVars) ->
    {V, Rest} = parse_select_item_elem_binary(DescVars),
    L = size(V) * 8,
    <<Num:L/signed-little>> = V,
    {Num, Rest}.

parse_select_column(Conn, Stmt, Column, DescVars, NextIndex) ->
    %% Parse DescVars and return items info and rest DescVars
    <<IscInfoNum:8, Rest/binary>> = DescVars,
    case isc_info_sql_name(IscInfoNum) of
    isc_info_sql_sqlda_seq ->
        {Num, Rest2} = parse_select_item_elem_int(Rest),
        parse_select_column(Conn, Stmt, Column#column{seq=Num}, Rest2, Num);
    isc_info_sql_type ->
        {Num, Rest2} = parse_select_item_elem_int(Rest),
        parse_select_column(Conn, Stmt, Column#column{type=sql_type(Num)}, Rest2, NextIndex);
    isc_info_sql_sub_type ->
        {_Num, Rest2} = parse_select_item_elem_int(Rest),
        parse_select_column(Conn, Stmt, Column, Rest2, NextIndex);
    isc_info_sql_scale ->
        {Num, Rest2} = parse_select_item_elem_int(Rest),
        parse_select_column(Conn, Stmt, Column#column{scale=Num}, Rest2, NextIndex);
    isc_info_sql_length ->
        {Num, Rest2} = parse_select_item_elem_int(Rest),
        parse_select_column(Conn, Stmt, Column#column{length=Num}, Rest2, NextIndex);
    isc_info_sql_null_ind ->
        {Num, Rest2} = parse_select_item_elem_int(Rest),
        NullInd = if Num =/= 0 -> true; Num =:= 0 -> false end,
        parse_select_column(Conn, Stmt, Column#column{null_ind=NullInd}, Rest2, NextIndex);
    isc_info_sql_field ->
        {_S, Rest2} = parse_select_item_elem_binary(Rest),
        parse_select_column(Conn, Stmt, Column, Rest2, NextIndex);
    isc_info_sql_relation ->
        {_S, Rest2} = parse_select_item_elem_binary(Rest),
        parse_select_column(Conn, Stmt, Column, Rest2, NextIndex);
    isc_info_sql_owner ->
        {_S, Rest2} = parse_select_item_elem_binary(Rest),
        parse_select_column(Conn, Stmt, Column, Rest2, NextIndex);
    isc_info_sql_alias ->
        {S, Rest2} = parse_select_item_elem_binary(Rest),
        parse_select_column(Conn, Stmt, Column#column{name=S}, Rest2, NextIndex);
    isc_info_truncated ->
        Rest2 = more_select_describe_vars(Conn, Stmt, NextIndex),
        parse_select_column(Conn, Stmt, Column, Rest2, NextIndex);
    isc_info_sql_describe_end ->
        {Conn, Column, Rest, Column#column.seq+1};
    isc_info_end ->
        {Conn, no_more_column}
    end.

parse_select_columns(Conn, Stmt, XSqlVars, DescVars, NextIndex) ->
    case parse_select_column(Conn, Stmt, #column{}, DescVars, NextIndex) of
    {C2, XSqlVar, Rest, NextIndex2} ->
        parse_select_columns(C2, Stmt, [XSqlVar | XSqlVars], Rest, NextIndex2);
    {C2, no_more_column} ->
        {C2, lists:reverse(XSqlVars)}
    end.

-spec get_prepare_statement_response(conn(), stmt()) -> {ok, stmt()} | {error, integer(), binary()}.
get_prepare_statement_response(Conn, Stmt) ->
    case get_response(Conn) of
    {op_response, _, Buf} ->
        << _21:8, _Len:16, StmtType:32/little, Rest/binary>> = Buf,
        StmtName = isc_info_sql_stmt_name(StmtType),
        Stmt2 = Stmt#stmt{stmt_type=StmtName},
        {_, XSqlVars} = case StmtName of
            isc_info_sql_stmt_select ->
                << _Skip:8/binary, DescVars/binary >> = Rest,
                parse_select_columns(Conn, Stmt2, [], DescVars, 1);
            isc_info_sql_stmt_exec_procedure ->
                << _Skip:8/binary, DescVars/binary >> = Rest,
                parse_select_columns(Conn, Stmt2, [], DescVars, 1);
            _ -> {Conn, []}
            end,
        {ok, Stmt2#stmt{xsqlvars=XSqlVars, rows=[]}};
    {error, ErrNo, Msg} -> {error, ErrNo, Msg}
    end.

get_blob_segment_list(<<>>, SegmentList) ->
    lists:reverse(SegmentList);
get_blob_segment_list(Buf, SegmentList) ->
    <<L:16/little, V:L/binary, Rest/binary>> = Buf,
    get_blob_segment_list(Rest, [V| SegmentList]).

get_blob_segment(Conn, BlobHandle, SegmentList) ->
    efirebirdsql_socket:send(Conn, op_get_segment(BlobHandle)),
    {op_response, F, Buf} = get_response(Conn),
    NewList = lists:flatten([SegmentList, get_blob_segment_list(Buf, [])]),
    case F of
    2 -> NewList;
    _ -> get_blob_segment(Conn, BlobHandle, NewList)
    end.

get_blob_data(Conn, BlobId) ->
    efirebirdsql_socket:send(Conn, op_open_blob2(BlobId, Conn#conn.trans_handle)),
    {op_response, BlobHandle, _} = get_response(Conn),
    SegmentList = get_blob_segment(Conn, BlobHandle, []),
    efirebirdsql_socket:send(Conn, op_close_blob(BlobHandle)),
    {op_response, 0, _} = get_response(Conn),
    R = list_to_binary(SegmentList),
    {ok, R}.

%% Upload Bin as a new blob in the current transaction and return its blob id,
%% which the caller then sends as a blr_quad parameter.
-spec create_blob(conn(), binary()) -> {ok, binary()} | {error, integer(), binary()}.
create_blob(Conn, Bin) ->
    efirebirdsql_socket:send(Conn, op_create_blob2(Conn#conn.trans_handle)),
    case get_create_blob_response(Conn) of
    {ok, BlobHandle, BlobId} ->
        case put_blob_segments(Conn, BlobHandle, Bin) of
        ok ->
            efirebirdsql_socket:send(Conn, op_close_blob(BlobHandle)),
            case get_response(Conn) of
            {op_response, _, _} -> {ok, BlobId};
            {error, ErrNo, Msg} -> {error, ErrNo, Msg}
            end;
        {error, ErrNo, Msg} -> {error, ErrNo, Msg}
        end;
    {error, ErrNo, Msg} -> {error, ErrNo, Msg}
    end.

put_blob_segments(_Conn, _BlobHandle, <<>>) ->
    ok;
put_blob_segments(Conn, BlobHandle, Bin) ->
    Len = min(byte_size(Bin), ?BLOB_SEGMENT_SIZE),
    <<Segment:Len/binary, Rest/binary>> = Bin,
    efirebirdsql_socket:send(Conn, op_put_segment(BlobHandle, Segment)),
    case get_response(Conn) of
    {op_response, _, _} -> put_blob_segments(Conn, BlobHandle, Rest);
    {error, ErrNo, Msg} -> {error, ErrNo, Msg}
    end.

%% The op_response to op_create_blob2 carries the blob handle in its handle
%% field and the new blob id in its object id field, which get_response/1 drops.
get_create_blob_response(Conn) ->
    case efirebirdsql_socket:recv(Conn, 4) of
    {ok, <<OpCode:32>>} ->
        case op_name(OpCode) of
        op_response ->
            {ok, <<BlobHandle:32, BlobId:8/binary, Len:32>>} = efirebirdsql_socket:recv(Conn, 16),
            if
                Len =/= 0 -> {ok, _} = efirebirdsql_socket:recv_align(Conn, Len);
                true -> ok
            end,
            case get_error_message(Conn) of
            {_, <<>>} -> {ok, BlobHandle, BlobId};
            {ErrNo, Msg} -> {error, ErrNo, Msg}
            end;
        op_dummy ->
            get_create_blob_response(Conn);
        _ ->
            {error, 0, <<"Unknown response">>}
        end;
    {error, Reason} ->
        socket_error(Reason)
    end.

convert_raw_value(_Conn, _XSqlVar, nil) ->
    nil;
convert_raw_value(Conn, XSqlVar, RawValue) ->
    CookedValue = case XSqlVar#column.type of
        long ->
            efirebirdsql_conv:parse_number(RawValue, XSqlVar#column.scale);
        short ->
            efirebirdsql_conv:parse_number(RawValue, XSqlVar#column.scale);
        int64 ->
            efirebirdsql_conv:parse_number(RawValue, XSqlVar#column.scale);
        int128 ->
            efirebirdsql_conv:parse_number(RawValue, XSqlVar#column.scale);
        quad ->
            efirebirdsql_conv:parse_number(RawValue, XSqlVar#column.scale);
        double ->
            L = size(RawValue) * 8, <<V:L/float>> = RawValue, V;
        float ->
            L = size(RawValue) * 8, <<V:L/float>> = RawValue, V;
        date ->
            efirebirdsql_conv:parse_date(RawValue);
        time ->
            efirebirdsql_conv:parse_time(RawValue);
        timestamp ->
            efirebirdsql_conv:parse_timestamp(RawValue);
        time_tz ->
            efirebirdsql_conv:parse_time_tz(RawValue);
        timestamp_tz ->
            efirebirdsql_conv:parse_timestamp_tz(RawValue);
        decimal_fixed ->
            efirebirdsql_decfloat:decimal_fixed_to_decimal(RawValue, XSqlVar#column.scale);
        decimal64 ->
            efirebirdsql_decfloat:decimal64_to_decimal(RawValue);
        decimal128 ->
            efirebirdsql_decfloat:decimal128_to_decimal(RawValue);
        blob ->
            {ok, B} = get_blob_data(Conn, RawValue),
            B;
        boolean ->
            if RawValue =:= <<1>> -> true; true -> false end;
        text ->
            list_to_binary(lists:reverse(lists:dropwhile(fun(32) -> true; (_) -> false end, lists:reverse(binary_to_list(RawValue)))));
        _ ->
            RawValue
        end,
    CookedValue.

convert_row(_Conn, [], [], Converted) ->
    ?DEBUG_FORMAT("convert_row() ~p~n", [Converted]),
    lists:reverse(Converted);
convert_row(Conn, XSqlVars, Row, Converted) ->
    [X | XRest] = XSqlVars,
    [R | RRest] = Row,
    V = convert_raw_value(Conn, X, R),
    convert_row(Conn, XRest, RRest, [{X#column.name, V} | Converted]).

convert_row(Conn, XSqlVars, Row) ->
    convert_row(Conn, XSqlVars, Row, []).

get_raw_value(Conn, XSqlVar) ->
    if
        XSqlVar#column.type =:= varying ->
            {ok, <<L:32>>} = efirebirdsql_socket:recv(Conn, 4);
        true ->
            L = case XSqlVar#column.type of
                text -> XSqlVar#column.length;
                long -> 4;
                short -> 4;
                int64 -> 8;
                int128 -> 16;
                quad -> 8;
                double -> 8;
                float -> 4;
                date -> 4;
                time -> 4;
                timestamp -> 8;
                time_tz -> 8;
                timestamp_tz -> 12;
                decimal_fixed -> 16;
                decimal64 -> 8;
                decimal128 ->  16;
                blob -> 8;
                array -> 8;
                boolean -> 1
                end
    end,
    if
        L =:= 0 ->
            <<"">>;
        L > 0 ->
            {ok, V} = efirebirdsql_socket:recv_align(Conn, L),
            V
    end.

get_raw_or_null_value(Conn, XSqlVar) ->
    V = get_raw_value(Conn, XSqlVar),
    {ok, NullFlag} = efirebirdsql_socket:recv(Conn, 4),
    case NullFlag of
    <<0,0,0,0>> -> {V, Conn};
    _ -> {nil, Conn}
    end.

get_row(Conn, [], Columns, _NullBitmap, _Idx) ->
    {lists:reverse(Columns), Conn};
get_row(Conn, XSqlVars, Columns, NullBitmap, Idx) ->
    [X | RestVars] = XSqlVars,
    if NullBitmap band (1 bsl Idx) =/= 0 ->
            V = nil;
        true ->
            V = get_raw_value(Conn, X)
        end,
    get_row(Conn, RestVars, [V | Columns], NullBitmap, Idx + 1).

get_row(Conn, [], Columns) ->
    {lists:reverse(Columns), Conn};
get_row(Conn, XSqlVars, Columns) ->
    [X | RestVars] = XSqlVars,
    {V, C2} = get_raw_or_null_value(Conn, X),
    get_row(C2, RestVars, [V | Columns]).

get_fetch_response(_Conn, _Stmt, Status, 0, _XSqlVars, Results) ->
    %% {list_of_response, more_data}
    {lists:reverse(Results), if Status =/= 100 -> true; Status =:= 100 -> false end};
get_fetch_response(Conn, Stmt, _Status, _Count, XSqlVars, Results) ->
    {Row, S3} = if
        Conn#conn.accept_version >= 13 ->
            NullBitmap = efirebirdsql_socket:recv_null_bitmap(Conn, length(Stmt#stmt.xsqlvars)),
            get_row(Conn, XSqlVars, [], NullBitmap, 0);
        Conn#conn.accept_version < 13 ->
            get_row(Conn, XSqlVars, [])
        end,
    NewResults = [Row | Results],
    % Peek at the next opcode before committing to a full op_fetch_response read.
    % Firebird may send op_response (an error) here instead of another
    % op_fetch_response continuation header when an exception occurs mid-batch.
    {ok, <<NextOpCode:32>>} = efirebirdsql_socket:recv(S3, 4),
    case op_name(NextOpCode) of
    op_fetch_response ->
        {ok, <<NewStatus:32, NewCount:32>>} = efirebirdsql_socket:recv(S3, 8),
        get_fetch_response(Conn, Stmt, NewStatus, NewCount, XSqlVars, NewResults);
    op_response ->
        {ok, <<_Handle:32, _ObjectID:64, Len:32>>} = efirebirdsql_socket:recv(S3, 16),
        if
            Len =/= 0 -> efirebirdsql_socket:recv_align(S3, Len);
            true -> ok
        end,
        {ErrNo, Msg} = get_error_message(S3),
        case Msg of
        <<>> -> {error, 0, <<"opFetchResponse:Internal Error">>};
        _ -> {error, ErrNo, Msg}
        end;
    _ ->
        {error, 0, <<"opFetchResponse:Internal Error">>}
    end.

-spec get_fetch_response(conn(), stmt()) -> {ok, list(), boolean()} | {error, integer(), binary()}.
get_fetch_response(Conn, Stmt) ->
    case get_response(Conn) of
    {op_fetch_response, Status, Count} ->
        case get_fetch_response(Conn, Stmt, Status, Count, Stmt#stmt.xsqlvars, []) of
        {Results, MoreData} ->
            {ok, Results, MoreData};
        {error, ErrNo, Msg} ->
            {error, ErrNo, Msg}
        end;
    {error, ErrNo, Msg} ->
        {error, ErrNo, Msg}
    end.

get_sql_response(Conn, Stmt) ->
    case get_response(Conn) of
    {op_sql_response, Count} ->
        case Count of
        0 ->
            {[], Conn};
        _ ->
            if
                Conn#conn.accept_version >= 13 ->
                    NullBitmap = efirebirdsql_socket:recv_null_bitmap(Conn, length(Stmt#stmt.xsqlvars)),
                    get_row(Conn, Stmt#stmt.xsqlvars, [], NullBitmap, 0);
                Conn#conn.accept_version < 13 ->
                    get_row(Conn, Stmt#stmt.xsqlvars, [])
            end
        end;
    {error, ErrNo, Msg} ->
        {error, ErrNo, Msg}
    end.

op_name(1) -> op_connect;
op_name(2) -> op_exit;
op_name(3) -> op_accept;
op_name(4) -> op_reject;
op_name(5) -> op_protocol;
op_name(6) -> op_disconnect;
op_name(9) -> op_response;
op_name(19) -> op_attach;
op_name(20) -> op_create;
op_name(21) -> op_detach;
op_name(29) -> op_transaction;
op_name(30) -> op_commit;
op_name(31) -> op_rollback;
op_name(35) -> op_open_blob;
op_name(36) -> op_get_segment;
op_name(37) -> op_put_segment;
op_name(39) -> op_close_blob;
op_name(40) -> op_info_database;
op_name(42) -> op_info_transaction;
op_name(44) -> op_batch_segments;
op_name(48) -> op_que_events;
op_name(49) -> op_cancel_events;
op_name(50) -> op_commit_retaining;
op_name(52) -> op_event;
op_name(53) -> op_connect_request;
op_name(56) -> op_open_blob2;
op_name(57) -> op_create_blob2;
op_name(62) -> op_allocate_statement;
op_name(63) -> op_execute;
op_name(64) -> op_exec_immediate;
op_name(65) -> op_fetch;
op_name(66) -> op_fetch_response;
op_name(67) -> op_free_statement;
op_name(68) -> op_prepare_statement;
op_name(70) -> op_info_sql;
op_name(71) -> op_dummy;
op_name(76) -> op_execute2;
op_name(78) -> op_sql_response;
op_name(81) -> op_drop_database;
op_name(82) -> op_service_attach;
op_name(83) -> op_service_detach;
op_name(84) -> op_service_info;
op_name(85) -> op_service_start;
op_name(86) -> op_rollback_retaining;
%% FB3
op_name(87) -> op_update_account_info;
op_name(88) -> op_authenticate_user;
op_name(89) -> op_partial;
op_name(90) -> op_trusted_auth;
op_name(91) -> op_cancel;
op_name(92) -> op_cont_auth;
op_name(93) -> op_ping;
op_name(94) -> op_accept_data;
op_name(95) -> op_abort_aux_connection;
op_name(96) -> op_crypt;
op_name(97) -> op_crypt_key_callback;
op_name(98) -> op_cond_accept.

-spec op_val(atom()) -> integer().
op_val(op_connect) -> 1;
op_val(op_exit) -> 2;
op_val(op_accept) -> 3;
op_val(op_reject) -> 4;
op_val(op_protocol) -> 5;
op_val(op_disconnect) -> 6;
op_val(op_response) -> 9;
op_val(op_attach) -> 19;
op_val(op_create) -> 20;
op_val(op_detach) -> 21;
op_val(op_transaction) -> 29;
op_val(op_commit) -> 30;
op_val(op_rollback) -> 31;
op_val(op_open_blob) -> 35;
op_val(op_get_segment) -> 36;
op_val(op_put_segment) -> 37;
op_val(op_close_blob) -> 39;
op_val(op_info_database) -> 40;
op_val(op_info_transaction) -> 42;
op_val(op_batch_segments) -> 44;
op_val(op_que_events) -> 48;
op_val(op_cancel_events) -> 49;
op_val(op_commit_retaining) -> 50;
op_val(op_event) -> 52;
op_val(op_connect_request) -> 53;
op_val(op_open_blob2) -> 56;
op_val(op_create_blob2) -> 57;
op_val(op_allocate_statement) -> 62;
op_val(op_execute) -> 63;
op_val(op_exec_immediate) -> 64;
op_val(op_fetch) -> 65;
op_val(op_fetch_response) -> 66;
op_val(op_free_statement) -> 67;
op_val(op_prepare_statement) -> 68;
op_val(op_info_sql) -> 70;
op_val(op_dummy) -> 71;
op_val(op_execute2) -> 76;
op_val(op_sql_response) -> 78;
op_val(op_drop_database) -> 81;
op_val(op_service_attach) -> 82;
op_val(op_service_detach) -> 83;
op_val(op_service_info) -> 84;
op_val(op_service_start) -> 85;
op_val(op_rollback_retaining) -> 86;
%% FB3
op_val(op_update_account_info) -> 87;
op_val(op_authenticate_user) -> 88;
op_val(op_partial) -> 89;
op_val(op_trusted_auth) -> 90;
op_val(op_cancel) -> 91;
op_val(op_cont_auth) -> 92;
op_val(op_ping) -> 93;
op_val(op_accept_data) -> 94;
op_val(op_abort_aux_connection) -> 95;
op_val(op_crypt) -> 96;
op_val(op_crypt_key_callback) -> 97;
op_val(op_cond_accept) -> 98.

sql_type(X) when X rem 2 == 1 -> sql_type(X band 16#FFFE);
sql_type(452) -> text;
sql_type(448) -> varying;
sql_type(500) -> short;
sql_type(496) -> long;
sql_type(482) -> float;
sql_type(480) -> double;
sql_type(530) -> d_float;
sql_type(510) -> timestamp;
sql_type(520) -> blob;
sql_type(540) -> array;
sql_type(550) -> quad;
sql_type(560) -> time;
sql_type(570) -> date;
sql_type(580) -> int64;
sql_type(32752) -> int128;
sql_type(32754) -> timestamp_tz;
sql_type(32756) -> time_tz;
sql_type(32758) -> decimal_fixed;   %% OBSOLATED
sql_type(32760) -> decimal64;
sql_type(32762) -> decimal128;
sql_type(32764) -> boolean;
sql_type(32766) -> nil.

isc_info_sql_name(Num) ->
    lists:nth(Num, [
    isc_info_end, isc_info_truncated, isc_info_error, isc_info_sql_select,
    isc_info_sql_bind, isc_info_sql_num_variables, isc_info_sql_describe_vars,
    isc_info_sql_describe_end, isc_info_sql_sqlda_seq, isc_info_sql_message_seq,
    isc_info_sql_type, isc_info_sql_sub_type, isc_info_sql_scale,
    isc_info_sql_length, isc_info_sql_null_ind, isc_info_sql_field,
    isc_info_sql_relation, isc_info_sql_owner, isc_info_sql_alias,
    isc_info_sql_sqlda_start, isc_info_sql_stmt_type, isc_info_sql_get_plan,
    isc_info_sql_records, isc_info_sql_batch_fetch,
    isc_info_sql_relation_alias]).

isc_info_sql_stmt_name(Num) ->
    lists:nth(Num, [
    isc_info_sql_stmt_select, isc_info_sql_stmt_insert,
    isc_info_sql_stmt_update, isc_info_sql_stmt_delete, isc_info_sql_stmt_ddl,
    isc_info_sql_stmt_get_segment, isc_info_sql_stmt_put_segment,
    isc_info_sql_stmt_exec_procedure, isc_info_sql_stmt_start_trans,
    isc_info_sql_stmt_commit, isc_info_sql_stmt_rollback,
    isc_info_sql_stmt_select_for_upd, isc_info_sql_stmt_set_generator,
    isc_info_sql_stmt_savepoint]).

