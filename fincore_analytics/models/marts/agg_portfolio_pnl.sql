-- One row per portfolio and date. total_pnl is the exact sum of
-- fct_daily_trades.realized_pnl for that portfolio and date. position_count
-- and total_market_value come from the marked portfolio snapshot.
with trade_pnl as (
    select
        portfolio_id,
        trade_date as pnl_date,
        sum(realized_pnl) as total_pnl
    from {{ ref('fct_daily_trades') }}
    where portfolio_id is not null
      and trade_date is not null
    group by 1, 2
),

positions as (
    select
        account_id as portfolio_id,
        as_of_date as pnl_date,
        count(*) as position_count,
        sum(mtm_usd) as total_market_value
    from {{ ref('stg_portfolio') }}
    where account_id is not null
      and as_of_date is not null
    group by 1, 2
),

portfolio_dates as (
    select portfolio_id, pnl_date from trade_pnl
    union
    select portfolio_id, pnl_date from positions
)

select
    portfolio_dates.portfolio_id,
    portfolio_dates.pnl_date,
    trade_pnl.total_pnl,
    coalesce(positions.position_count, 0) as position_count,
    positions.total_market_value
from portfolio_dates
left join trade_pnl
    on trade_pnl.portfolio_id = portfolio_dates.portfolio_id
    and trade_pnl.pnl_date = portfolio_dates.pnl_date
left join positions
    on positions.portfolio_id = portfolio_dates.portfolio_id
    and positions.pnl_date = portfolio_dates.pnl_date
