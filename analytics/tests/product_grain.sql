select merchant_id, product_id
from {{ ref('product_performance') }}
group by merchant_id, product_id
having count(*) > 1
