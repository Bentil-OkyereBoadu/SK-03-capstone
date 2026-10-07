-- Processed FIX trades land with the tag number as the column name.
-- Rename those tags, cast them, and coalesce blank descriptive text.
with source as (
    select * from {{ source('fincore_raw', 'trades') }}
),

renamed as (
    select
        nullif(trim("37"::text), '') as order_id,
        nullif(trim("11"::text), '') as client_order_id,
        nullif(trim("17"::text), '') as exec_id,
        nullif(trim("1"::text), '') as portfolio_id,
        nullif(
            regexp_replace(upper(trim("55"::text)), '[^A-Z0-9]', '', 'g'),
            ''
        ) as symbol,
        coalesce(
            nullif(upper(trim(side::text)), ''),
            case nullif(trim("54"::text), '')
                when '1' then 'BUY'
                when '2' then 'SELL'
            end
        ) as side,
        nullif(trim("54"::text), '') as side_code,
        nullif(trim("32"::text), '')::numeric(28, 8) as quantity,
        nullif(trim("38"::text), '')::numeric(28, 8) as order_quantity,
        nullif(trim("14"::text), '')::numeric(28, 8) as cum_quantity,
        nullif(trim("151"::text), '')::numeric(28, 8) as leaves_quantity,
        coalesce(
            nullif(trim("31"::text), '')::numeric(28, 8),
            nullif(trim("44"::text), '')::numeric(28, 8),
            nullif(trim("6"::text), '')::numeric(28, 8)
        ) as price,
        nullif(trim("44"::text), '')::numeric(28, 8) as order_price,
        nullif(trim("6"::text), '')::numeric(28, 8) as average_price,
        coalesce(nullif(upper(trim("15"::text)), ''), 'USD') as currency,
        to_date(nullif(trim("75"::text), ''), 'YYYYMMDD') as trade_date_raw,
        nullif(trim(transact_time::text), '')::timestamp as transact_time,
        case
            when nullif(trim("52"::text), '') ~ '^\d{8}-\d{2}:\d{2}:\d{2}\.\d+'
                then to_timestamp(trim("52"::text), 'YYYYMMDD-HH24:MI:SS.MS')
            when nullif(trim("52"::text), '') ~ '^\d{8}-\d{2}:\d{2}:\d{2}$'
                then to_timestamp(trim("52"::text), 'YYYYMMDD-HH24:MI:SS')
        end as sending_time,
        coalesce(nullif(trim("207"::text), ''), nullif(trim("30"::text), ''), '') as exchange,
        coalesce(nullif(trim("30"::text), ''), '') as last_market,
        coalesce(nullif(trim("167"::text), ''), '') as security_type,
        coalesce(nullif(trim("39"::text), ''), '') as order_status,
        coalesce(nullif(trim("40"::text), ''), '') as order_type,
        coalesce(nullif(trim("59"::text), ''), '') as time_in_force,
        coalesce(nullif(trim("150"::text), ''), '') as exec_type,
        coalesce(nullif(trim("35"::text), ''), '') as msg_type,
        coalesce(nullif(trim("8"::text), ''), '') as begin_string,
        nullif(trim("9"::text), '')::integer as body_length,
        nullif(trim("34"::text), '')::integer as msg_seq_num,
        coalesce(nullif(trim("49"::text), ''), '') as sender_comp_id,
        coalesce(nullif(trim("56"::text), ''), '') as target_comp_id,
        coalesce(nullif(trim("10"::text), ''), '') as checksum,
        nullif(trim(loaded_at::text), '')::timestamptz as loaded_at
    from source
)

select
    order_id,
    client_order_id,
    exec_id,
    portfolio_id,
    symbol,
    side,
    side_code,
    quantity,
    order_quantity,
    cum_quantity,
    leaves_quantity,
    price,
    order_price,
    average_price,
    currency,
    coalesce(trade_date_raw, transact_time::date) as trade_date,
    transact_time,
    sending_time,
    exchange,
    last_market,
    security_type,
    order_status,
    order_type,
    time_in_force,
    exec_type,
    msg_type,
    begin_string,
    body_length,
    msg_seq_num,
    sender_comp_id,
    target_comp_id,
    checksum,
    loaded_at
from renamed
