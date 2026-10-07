-- One row per trade. Realized P&L uses that day's equity close:
-- (close_price - average_price) * quantity * side_sign * fx_to_usd.
-- BUY is +1 and SELL is -1. A CCYUSD quote multiplies; a USDCCY quote divides.
with trades as (
    select * from {{ ref('stg_trades') }}
),

equity_closes as (
    select distinct on (quote_date, symbol)
        quote_date,
        symbol,
        close_price
    from {{ ref('stg_market_data') }}
    where asset_class = 'equity'
    order by quote_date, symbol, quote_ts desc nulls last, quote_id desc
),

fx_closes as (
    select distinct on (quote_date, symbol)
        quote_date,
        symbol,
        close_price
    from {{ ref('stg_market_data') }}
    where asset_class = 'fx'
    order by quote_date, symbol, quote_ts desc nulls last, quote_id desc
),

priced as (
    select
        trades.order_id,
        trades.client_order_id,
        trades.exec_id,
        trades.portfolio_id,
        trades.symbol,
        trades.side,
        trades.side_code,
        trades.quantity,
        trades.order_quantity,
        trades.cum_quantity,
        trades.leaves_quantity,
        trades.price,
        trades.order_price,
        trades.average_price,
        trades.currency,
        trades.trade_date,
        trades.transact_time,
        trades.sending_time,
        trades.exchange,
        trades.last_market,
        trades.security_type,
        trades.order_status,
        trades.order_type,
        trades.time_in_force,
        trades.exec_type,
        trades.msg_type,
        trades.begin_string,
        trades.body_length,
        trades.msg_seq_num,
        trades.sender_comp_id,
        trades.target_comp_id,
        trades.checksum,
        equity_closes.close_price,
        case
            when trades.currency = 'USD' then 1::numeric(28, 8)
            when ccy_usd.close_price is not null then ccy_usd.close_price
            when usd_ccy.close_price is not null and usd_ccy.close_price <> 0
                then (1::numeric / usd_ccy.close_price)::numeric(28, 8)
        end as fx_rate_to_usd,
        (
            (equity_closes.close_price - trades.average_price)
            * trades.quantity
            * case trades.side
                when 'BUY' then 1::numeric
                when 'SELL' then -1::numeric
            end
        ) as local_pnl,
        ccy_usd.close_price as ccy_usd_rate,
        usd_ccy.close_price as usd_ccy_rate
    from trades
    left join equity_closes
        on equity_closes.symbol = trades.symbol
        and equity_closes.quote_date = trades.trade_date
    left join fx_closes as ccy_usd
        on ccy_usd.quote_date = trades.trade_date
        and ccy_usd.symbol = trades.currency || 'USD'
    left join fx_closes as usd_ccy
        on usd_ccy.quote_date = trades.trade_date
        and usd_ccy.symbol = 'USD' || trades.currency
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
    trade_date,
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
    close_price,
    fx_rate_to_usd,
    case
        when local_pnl is null then null
        when currency = 'USD' then local_pnl
        when ccy_usd_rate is not null then local_pnl * ccy_usd_rate
        when usd_ccy_rate is not null and usd_ccy_rate <> 0 then local_pnl / usd_ccy_rate
    end::numeric(28, 8) as realized_pnl
from priced
