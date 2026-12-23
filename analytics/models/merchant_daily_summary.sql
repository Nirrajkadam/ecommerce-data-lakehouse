select *
from read_parquet('{{ env_var("DAILY_LAKE", "../data/daily") }}/exports/merchant_daily_summary/*.parquet')
