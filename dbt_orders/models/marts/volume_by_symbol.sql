with trades as (
    select * from {{ ref('stg_stocks') }}
)

select
    symbol,
    count(*) as total_trades,
    round(sum(trade_value), 2) as total_volume,
    round(avg(price), 2) as avg_price,
    countif(is_sell) as sell_trades,
    countif(not is_sell) as buy_trades,
    round(countif(is_sell) / count(*) * 100, 1) as sell_rate_pct
from trades
group by symbol
order by total_volume desc