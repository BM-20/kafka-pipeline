with source as (
    select * from {{ source('kafka_orders', 'orders') }}
),

staged as (
    select
        trade_id,
        symbol,
        price,
        quantity,
        action,
        exchange,
        trader_type,
        volume,
        change_pct,
        timestamp,
        round(price * quantity, 2) as trade_value,
        case
            when action = 'sell' then true
            else false
        end as is_sell
    from source
    where price > 0
      and quantity > 0
      and trade_id is not null
)

select * from staged