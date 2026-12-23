select *
from read_parquet('{{ env_var("DAILY_LAKE", "../data/daily") }}/exports/customer_360/*.parquet')
