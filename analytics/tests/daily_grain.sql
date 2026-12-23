select merchant_id, event_date
from {{ ref('merchant_daily_summary') }}
group by merchant_id, event_date
having count(*) > 1
