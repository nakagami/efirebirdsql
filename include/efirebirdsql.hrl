%%% The MIT License (MIT)
%%% Copyright (c) 2016-2022 Hajime Nakagami<nakagami@gmail.com>

-record(column, {
    name :: binary() | undefined,
    seq :: pos_integer() | undefined,
    type :: atom() | undefined,
    scale :: -1 | pos_integer() | undefined,
    length :: -1 | pos_integer() | undefined,
    null_ind :: true | false |undefined
}).

-type column() :: #column{}.

-record(conn, {
    sock,
    user :: string(),
    password :: string(),
    charset :: atom(),
    auto_commit :: boolean(),
    client_private :: integer(),
    client_public :: integer(),
    auth_data :: string() | undefined,
    auth_plugin :: string(),
    wire_crypt :: boolean(),
    wire_crypt_version = 0 :: non_neg_integer(),
    read_state,     % wire crypto stream state
    write_state,    % wire crypto stream state
    db_handle,
    trans_handle,
    accept_version,
    timezone :: string() | nil,
    lock_timeout :: integer() | nil,  %% isc_tpb_lock_timeout seconds, nil = disabled
    process_name :: string() | nil,   %% isc_dpb_process_name, nil = not sent
    process_id :: integer() | nil,    %% isc_dpb_process_id, nil = not sent
    ping_timeout = 15000 :: timeout() %% gen_tcp:recv timeout for ping/1 (ms); infinity = old blocking behavior
}).

-type conn() :: #conn{}.

-record(stmt, {
    sql :: binary() | undefined,
    stmt_handle = nil,
    stmt_type = nil,
    xsqlvars = [],
    rows = nil,      %% segment rows values
    more_data = false,  %% has more rows
    closed = true
}).

-type stmt() :: #stmt{}.

-record(state, {
    parameters = [],
    connection,
    statement,
    error_no,
    error_message
}).

-type state() :: #state{}.
