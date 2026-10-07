-- One row per processed quote. Blank text is coalesced and close_price must be > 0.
with source as (
    select * from {{ source('fincore_raw', 'market_data') }}
),

typed as (
    select
        nullif(trim(quote_id::text), '') as quote_id,
        nullif(trim(quote_ts::text), '')::timestamptz as quote_ts,
        coalesce(nullif(lower(trim(asset_class::text)), ''), 'unknown') as asset_class,
        nullif(trim(close_price::text), '')::numeric(18, 8) as close_price,
        coalesce(nullif(trim(symbol::text), ''), '') as symbol_raw,
        coalesce(nullif(trim(pair::text), ''), '') as pair,
        coalesce(nullif(trim(ticker::text), ''), '') as ticker,
        coalesce(nullif(trim(exchange::text), ''), '') as exchange,
        coalesce(nullif(upper(trim(currency::text)), ''), '') as currency,
        nullif(trim(bid::text), '')::numeric(18, 8) as bid,
        nullif(trim(ask::text), '')::numeric(18, 8) as ask,
        nullif(trim(last::text), '')::numeric(18, 8) as last,
        nullif(trim(mid::text), '')::numeric(18, 8) as mid,
        nullif(trim(bid_size::text), '')::numeric(28, 8) as bid_size,
        nullif(trim(ask_size::text), '')::numeric(28, 8) as ask_size,
        nullif(trim(volume::text), '')::numeric(28, 8) as volume,
        coalesce(nullif(trim(base_ccy::text), ''), '') as base_ccy,
        coalesce(nullif(trim(quote_ccy::text), ''), '') as quote_ccy,
        coalesce(nullif(trim(isin::text), ''), '') as isin,
        coalesce(nullif(trim(issuer::text), ''), '') as issuer,
        nullif(trim(coupon_pct::text), '')::numeric(12, 4) as coupon_pct,
        nullif(trim(maturity::text), '') as maturity,
        nullif(trim(bid_yield::text), '')::numeric(18, 8) as bid_yield,
        nullif(trim(ask_yield::text), '')::numeric(18, 8) as ask_yield,
        nullif(trim(bid_price::text), '')::numeric(18, 8) as bid_price,
        nullif(trim(ask_price::text), '')::numeric(18, 8) as ask_price,
        coalesce(nullif(trim(underlying::text), ''), '') as underlying,
        nullif(trim(expiry::text), '') as expiry,
        nullif(trim(open_interest::text), '')::numeric(28, 8) as open_interest,
        coalesce(nullif(trim(source_file::text), ''), '') as source_file,
        nullif(trim(loaded_at::text), '')::timestamptz as loaded_at
    from source
),

canonical as (
    select
        quote_id,
        quote_ts,
        (quote_ts at time zone 'UTC')::date as quote_date,
        asset_class,
        nullif(
            regexp_replace(
                upper(
                    case asset_class
                        when 'fx' then pair
                        when 'fixed_income' then ticker
                        else symbol_raw
                    end
                ),
                '[^A-Z0-9]',
                '',
                'g'
            ),
            ''
        ) as symbol,
        exchange,
        currency,
        close_price,
        bid,
        ask,
        last,
        mid,
        bid_size,
        ask_size,
        volume,
        pair,
        base_ccy,
        quote_ccy,
        isin,
        ticker,
        issuer,
        coupon_pct,
        maturity,
        bid_yield,
        ask_yield,
        bid_price,
        ask_price,
        underlying,
        expiry,
        open_interest,
        source_file,
        loaded_at
    from typed
)

select *
from canonical
where close_price > 0
  and symbol is not null
