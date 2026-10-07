-- Fails when agg_portfolio_pnl.total_pnl is not the exact sum of
-- fct_daily_trades.realized_pnl for the same portfolio and date.
-- A portfolio-date with no trades has a null sum on both sides.
with trade_totals as (
    select
        portfolio_id,
        trade_date as pnl_date,
        sum(realized_pnl) as total_pnl
    from {{ ref('fct_daily_trades') }}
    where portfolio_id is not null
      and trade_date is not null
    group by 1, 2
),

compared as (
    select
        coalesce(agg.portfolio_id, trade_totals.portfolio_id) as portfolio_id,
        coalesce(agg.pnl_date, trade_totals.pnl_date) as pnl_date,
        agg.total_pnl as agg_total_pnl,
        trade_totals.total_pnl as trade_total_pnl
    from {{ ref('agg_portfolio_pnl') }} as agg
    full outer join trade_totals
        on agg.portfolio_id = trade_totals.portfolio_id
        and agg.pnl_date = trade_totals.pnl_date
)

select
    portfolio_id,
    pnl_date,
    agg_total_pnl,
    trade_total_pnl
from compared
where agg_total_pnl is distinct from trade_total_pnl
