-- Lets signed-in users read the two petrol figures, which turns on the petrol
-- comparisons (receipt, month in review, Status tile) and their Settings
-- fields. Only adds two columns to the end of the view; the app hides all of
-- those until this has been run.
create or replace view public.tracker_settings_public as
select id, home_rate_per_kwh, public_rate_per_kwh, battery_capacity_kwh, home_radius_m,
       poll_interval_minutes, pct_limit_enabled, auto_stop_at_pct, restart_at_pct,
       time_window_enabled, window_start_time, window_end_time, polling_paused,
       next_poll_at, next_poll_reason, start_requested_at, fast_until,
       petrol_price_per_l, petrol_l_per_100km
from public.tracker_settings;
