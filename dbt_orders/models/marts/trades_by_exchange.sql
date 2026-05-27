with trades as (
    select * from {{ ref('stg_stocks') }}
)

select
    exchange,
    count(*) as total_trades,
    round(sum(trade_value), 2) as total_volume,
    round(avg(trade_value), 2) as avg_trade_value,
    countif(is_sell) as sell_trades,
    countif(not is_sell) as buy_trades
from trades
group by exchange
order by total_trades desc