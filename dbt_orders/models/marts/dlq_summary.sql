with trades as (
    select * from {{ ref('stg_stocks') }}
),

totals as (
    select
        count(*) as total_trades,
        countif(is_sell) as total_sells,
        countif(not is_sell) as total_buys,
        round(sum(trade_value), 2) as total_volume,
        round(avg(price), 2) as avg_price
    from trades
)

select * from totals