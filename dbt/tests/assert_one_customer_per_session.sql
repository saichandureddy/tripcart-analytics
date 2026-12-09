select session_id
from {{ref('stg_clickstream_events')}}
group by session_id
having count(distinct customer_id) > 1