with merchants as (
    select sum(total_orders) as orders, sum(total_revenue) as revenue
    from {{ ref('merchant_daily_summary') }}
), customers as (
    select sum(total_orders) as orders, sum(total_lifetime_value) as revenue
    from {{ ref('customer_360') }}
)
select merchants.orders, customers.orders as customer_orders
from merchants cross join customers
where merchants.orders is null or customers.orders is null
   or merchants.orders <> customers.orders
   or abs(merchants.revenue - customers.revenue) > 0.01
