"""
Polls the BYD vehicle API (via pyBYD) once, writes a telemetry snapshot to
Supabase, and opens/closes a charging_sessions row whenever a charging
start/stop transition is detected between this poll and the previous one.

Run on a schedule (see .github/workflows/poll.yml) — every invocation is a
single poll-and-exit, not a long-running loop.

Required environment variables:
    BYD_USERNAME, BYD_PASSWORD        - BYD account credentials
    BYD_COUNTRY_CODE                  - e.g. "AU"
    BYD_CONTROL_PIN                   - optional, only needed for remote commands
    SUPABASE_URL                      - e.g. https://xxxx.supabase.co
    SUPABASE_SERVICE_KEY              - service_role key (bypasses RLS). Never
                                         the anon/publishable key — this script
                                         needs write access.

Field notes (confirmed against pyBYD 0.0.75 source, not guessed):
    - Battery %:      ChargingStatus.soc (preferred) or realtime.elec_percent (fallback)
    - Charging state: ChargingStatus.charging_state (preferred) or
                       realtime.charging_state enum (fallback)
    - Odometer:       realtime.total_mileage
    - GPS:             gps.latitude / gps.longitude

    charging_power_kw comes from the "chargePower" field in the raw API
    response (unit confirmed via the accompanying "chargePowerUnit": "kW").
    This field isn't yet mapped as a typed attribute on pyBYD's
    ChargingStatus model as of 0.0.75, so it's read directly from
    `.raw`. energy_added_kwh is computed by trapezoidal integration of
    this value across every snapshot taken during a charging session
    (i.e. actual metered energy over time), falling back to a
    battery-capacity-% estimate only if fewer than two power readings
    are available for that session.
"""

from __future__ import annotations

import asyncio
import math
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import requests
from pybyd import BydClient, BydConfig
from pybyd.exceptions import BydAuthenticationError, BydError
from pybyd.models.realtime import ChargingState
from scheduler import poll_step

SUPABASE_URL = os.environ["SUPABASE_URL"].rstrip("/")
SUPABASE_SERVICE_KEY = os.environ["SUPABASE_SERVICE_KEY"]

HEADERS = {
    "apikey": SUPABASE_SERVICE_KEY,
    "Authorization": f"Bearer {SUPABASE_SERVICE_KEY}",
    "Content-Type": "application/json",
}


def sb_get(table: str, params: dict | list[tuple[str, str]]) -> list[dict]:
    resp = requests.get(f"{SUPABASE_URL}/rest/v1/{table}", headers=HEADERS, params=params, timeout=15)
    resp.raise_for_status()
    return resp.json()


def sb_insert(table: str, row: dict) -> dict:
    resp = requests.post(
        f"{SUPABASE_URL}/rest/v1/{table}",
        headers={**HEADERS, "Prefer": "return=representation"},
        json=row,
        timeout=15,
    )
    resp.raise_for_status()
    result = resp.json()
    return result[0] if isinstance(result, list) else result


def sb_patch(table: str, row_id: int, updates: dict) -> None:
    resp = requests.patch(
        f"{SUPABASE_URL}/rest/v1/{table}",
        headers=HEADERS,
        params={"id": f"eq.{row_id}"},
        json=updates,
        timeout=15,
    )
    resp.raise_for_status()


def get_last_snapshot() -> dict | None:
    rows = sb_get("vehicle_snapshots", {"order": "recorded_at.desc", "limit": "1"})
    return rows[0] if rows else None


def get_open_session() -> dict | None:
    rows = sb_get("charging_sessions", {"ended_at": "is.null", "order": "started_at.desc", "limit": "1"})
    return rows[0] if rows else None


def get_last_closed_session() -> dict | None:
    rows = sb_get(
        "charging_sessions",
        {"ended_at": "not.is.null", "order": "ended_at.desc", "limit": "1"},
    )
    return rows[0] if rows else None


def parse_ts(s: str) -> datetime:
    s = s.strip()
    if re.search(r"[+-]\d{2}$", s):  # e.g. "...+00" -> "...+00:00"
        s += ":00"
    return datetime.fromisoformat(s)


def integrate_energy_kwh(session_start: str, session_end: str) -> float | None:
    """Trapezoidal integration of charging_power_kw across every snapshot
    taken between session_start and session_end. Returns None if fewer
    than two usable power readings exist, so the caller can fall back to
    the %-based estimate.

    The final snapshot in a session (the one that detected charging had
    stopped) always has charging_power_kw = null by definition — the car
    wasn't charging anymore when it was taken. Rather than dropping that
    trailing gap entirely (which silently loses however long it had been
    since the last real reading), the last known charging power is held
    flat through to session_end. This assumes power stayed roughly level
    right up to disconnect, which is the best available estimate without
    a real reading in that window.
    """
    snapshots = sb_get(
        "vehicle_snapshots",
        [
            ("recorded_at", f"gte.{session_start}"),
            ("recorded_at", f"lte.{session_end}"),
            ("order", "recorded_at.asc"),
        ],
    )
    usable = [s for s in snapshots if s.get("charging_power_kw") is not None]
    if len(usable) < 2:
        return None

    total_kwh = 0.0
    for prev, curr in zip(usable, usable[1:]):
        t0, t1 = parse_ts(prev["recorded_at"]), parse_ts(curr["recorded_at"])
        hours = (t1 - t0).total_seconds() / 3600.0
        if hours <= 0:
            continue
        p0, p1 = float(prev["charging_power_kw"]), float(curr["charging_power_kw"])
        total_kwh += (p0 + p1) / 2.0 * hours

    # Hold the last known power flat from the final real reading to the
    # actual session end, instead of dropping that trailing gap.
    last_reading_t = parse_ts(usable[-1]["recorded_at"])
    end_t = parse_ts(session_end)
    trailing_hours = (end_t - last_reading_t).total_seconds() / 3600.0
    if trailing_hours > 0:
        total_kwh += float(usable[-1]["charging_power_kw"]) * trailing_hours

    return total_kwh


# Midpoint of the two real efficiency measurements this was calibrated
# against: the de 10A charger's own display (9.5A @ 235.9V = 2.24kW AC)
# against our tracked 1.9kW DC in the same session (85%), and the OEM
# 8A charger's rated 1.8kW against its long-observed ~1.5kW DC (83%).
ASSUMED_CHARGE_EFFICIENCY = 0.845


def detect_charger(session_start: str, session_end: str) -> int | None:
    """Which charger a home session used, from its own observed power
    rather than a manually-maintained "default" flag. The OEM (1.8kW)
    and de (2.2kW) chargers produce DC ranges that don't overlap --
    confirmed from real sessions: OEM consistently ~1.3-1.5kW, de
    consistently ~1.9kW -- so matching the session's average power
    against each charger's expected_dc (draw_kw x ASSUMED_CHARGE_EFFICIENCY)
    reliably tells them apart without Dan ever flagging which is
    "current". A static default was tried first and confirmed to go
    silently stale the moment the physical charger actually in use
    changed, misattributing cost and producing an impossible >100%
    efficiency figure on one real session before this replaced it.

    Returns None (left unresolved, not guessed) if there's no power
    data for the session at all -- happens only for a near-instant
    session with no real reading in between.
    """
    snapshots = sb_get(
        "vehicle_snapshots",
        [
            ("recorded_at", f"gte.{session_start}"),
            ("recorded_at", f"lte.{session_end}"),
            ("select", "charging_power_kw"),
        ],
    )
    readings = [float(s["charging_power_kw"]) for s in snapshots if s.get("charging_power_kw") is not None]
    if not readings:
        return None
    observed_avg = sum(readings) / len(readings)

    chargers = sb_get("chargers", {"select": "id,draw_kw"})
    candidates = [c for c in chargers if c.get("draw_kw") is not None]
    if not candidates:
        return None
    best = min(candidates, key=lambda c: abs(observed_avg - float(c["draw_kw"]) * ASSUMED_CHARGE_EFFICIENCY))
    return best["id"]


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two lat/lon points, in metres."""
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lon2 - lon1)
    a = math.sin(d_phi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(d_lambda / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def classify_location(lat: float | None, lon: float | None, settings: dict) -> str:
    """Returns 'home', 'public', or 'unknown' based on distance from the
    home coordinates stored in tracker_settings.
    """
    home_lat, home_lon = settings.get("home_latitude"), settings.get("home_longitude")
    if lat is None or lon is None or home_lat is None or home_lon is None:
        return "unknown"
    distance = haversine_m(lat, lon, home_lat, home_lon)
    return "home" if distance <= settings["home_radius_m"] else "public"


# Home chargers here are 8A/10A granny chargers (~1.9 kW observed), and
# public AC starts at 7 kW, with DC fast charging far above that. So a
# charge with no location that runs slower than this is home. Needed
# because BYD stopped answering GPS requests for this car in Nov 2026.
HOME_MAX_KW = 3.0
LABEL_BY_SPEED = "Home (matched by charging speed)"


def home_by_speed(power_kw) -> bool:
    """True when a charging power reading only a home charger would give."""
    try:
        return power_kw is not None and 0 < float(power_kw) <= HOME_MAX_KW
    except (TypeError, ValueError):
        return False


def session_avg_power_kw(started_at: str, ended_at: str) -> float | None:
    """Average charging power seen across a session's snapshots."""
    rows = sb_get("vehicle_snapshots", [
        ("select", "charging_power_kw"),
        ("recorded_at", f"gte.{started_at}"),
        ("recorded_at", f"lte.{ended_at}"),
        ("is_charging", "eq.true"),
        ("charging_power_kw", "gt.0"),
    ])
    vals = [float(r["charging_power_kw"]) for r in rows if r.get("charging_power_kw") is not None]
    return sum(vals) / len(vals) if vals else None


def reverse_geocode(lat: float | None, lon: float | None) -> str | None:
    """Human-readable "Suburb, State" for a coordinate, via OpenStreetMap's
    free Nominatim API. Called once per session (at most a few times a
    day), nowhere near Nominatim's 1-request/second usage-policy limit.
    A descriptive User-Agent is required by that policy -- a missing one
    returns a 403, not just a stylistic nicety. Never raises: a failed
    geocode just means a null label, which the UI already falls back to
    coordinates for -- this isn't allowed to block session recording.
    """
    if lat is None or lon is None:
        return None
    try:
        resp = requests.get(
            "https://nominatim.openstreetmap.org/reverse",
            params={"lat": lat, "lon": lon, "format": "jsonv2", "zoom": 14, "addressdetails": 1},
            headers={"User-Agent": "byd-atto3-charging-tracker/1.0 (personal project)"},
            timeout=10,
        )
        resp.raise_for_status()
        addr = resp.json().get("address", {})
        locality = addr.get("suburb") or addr.get("town") or addr.get("city") or addr.get("village")
        state = addr.get("state")
        au_state_abbrev = {
            "New South Wales": "NSW", "Victoria": "VIC", "Queensland": "QLD",
            "Western Australia": "WA", "South Australia": "SA", "Tasmania": "TAS",
            "Australian Capital Territory": "ACT", "Northern Territory": "NT",
        }
        state = au_state_abbrev.get(state, state)
        if locality and state:
            return f"{locality}, {state}"
        return locality or state
    except Exception as exc:
        print(f"reverse_geocode failed (non-fatal): {exc}")
        return None


NTFY_TOPIC = os.environ.get("NTFY_TOPIC")
VEHICLE_TZ = ZoneInfo("Australia/Sydney")


def time_weighted_rate(
    start_dt: datetime, end_dt: datetime, default_rate: float, rate_windows: list[dict], tz: ZoneInfo = VEHICLE_TZ
) -> float:
    """Energy-weighted average $/kWh for a session spanning start_dt to
    end_dt, given a set of hour-of-day rate windows plus a default rate
    for any hour none of them cover.

    Assumes constant power draw for the session (true for these AC
    portable chargers -- confirmed no ramp/taper, same assumption
    kwh_drawn already relies on), so weighting by TIME in each window
    is exactly equivalent to weighting by ENERGY in each window. That
    equivalence is what lets this plug straight into the existing
    generated `cost` column (kwh * electricity_rate) with zero schema
    change to charging_sessions: storing this function's result as
    electricity_rate makes kwh * electricity_rate land on the exact
    time-weighted cost, not an approximation.

    rate_windows: [{"start_hour": int 0-23, "end_hour": int 0-24}, ...].
    end_hour <= start_hour means a window wrapping past midnight (e.g.
    22 -> 6), handled by the cyclic hour-of-day check below rather
    than a numeric start<end comparison, which would get wrap-around
    wrong.

    Verified against 12 cases (plain windows, boundary-straddling
    sessions symmetric and asymmetric, wrap-around windows, a 48-hour
    multi-day session, three-window sessions) including two
    independent brute-force minute-by-minute cross-checks, before
    this was wired into session-close.
    """
    total_seconds = (end_dt - start_dt).total_seconds()
    if total_seconds <= 0:
        return default_rate

    def rate_for_hour(hour_of_day: int) -> float:
        for w in rate_windows:
            sh, eh = w["start_hour"], w["end_hour"]
            if sh < eh:
                if sh <= hour_of_day < eh:
                    return w["rate_per_kwh"]
            else:  # wraps past midnight
                if hour_of_day >= sh or hour_of_day < eh:
                    return w["rate_per_kwh"]
        return default_rate

    total_weighted = 0.0
    cursor = start_dt.astimezone(tz)
    end_local = end_dt.astimezone(tz)
    while cursor < end_local:
        next_boundary = cursor.replace(minute=0, second=0, microsecond=0) + timedelta(hours=1)
        segment_end = min(next_boundary, end_local)
        segment_seconds = (segment_end - cursor).total_seconds()
        total_weighted += segment_seconds * rate_for_hour(cursor.hour)
        cursor = segment_end

    return total_weighted / total_seconds


def notify_auto_stop(success: bool, pct: float, reason: str) -> None:
    if not NTFY_TOPIC:
        print("notify skipped: NTFY_TOPIC is not set", file=sys.stderr)
        return

    if success:
        title = "BYD Atto 3 \u2014 auto-stop sent"
        message = f"Battery at {pct}% \u2014 {reason}, stop command sent. Will retry next poll if it doesn't take effect."
    else:
        title = "BYD Atto 3 \u2014 auto-stop FAILED"
        message = f"Battery at {pct}% \u2014 {reason}, but the stop command errored. Will retry next poll \u2014 check manually if this keeps failing."

    try:
        resp = requests.post(
            f"https://ntfy.sh/{NTFY_TOPIC}",
            data=message.encode("utf-8"),
            headers={"Title": title.encode("utf-8"), "Priority": "high"},
            timeout=10,
        )
        print(f"ntfy auto-stop notification sent: status={resp.status_code}")
    except Exception as exc:  # noqa: BLE001
        print(f"warning: ntfy notification failed: {exc}", file=sys.stderr)


def notify_auto_start(success: bool, pct: float, reason: str) -> None:
    if not NTFY_TOPIC:
        print("notify skipped: NTFY_TOPIC is not set", file=sys.stderr)
        return

    if success:
        title = "BYD Atto 3 \u2014 auto-start sent"
        message = f"Battery at {pct}% \u2014 {reason}, start command sent."
    else:
        title = "BYD Atto 3 \u2014 auto-start FAILED"
        message = f"Battery at {pct}% \u2014 {reason}, but the start command errored. Will retry next poll."

    try:
        resp = requests.post(
            f"https://ntfy.sh/{NTFY_TOPIC}",
            data=message.encode("utf-8"),
            headers={"Title": title.encode("utf-8"), "Priority": "default"},
            timeout=10,
        )
        print(f"ntfy auto-start notification sent: status={resp.status_code}")
    except Exception as exc:  # noqa: BLE001
        print(f"warning: ntfy notification failed: {exc}", file=sys.stderr)


def notify_schedule_sync_failed(window_start: str, window_end: str, exc: Exception) -> None:
    """Deliberately lower priority than the stop/start notifications --
    this means the car's own native scheduled-charging display might be
    briefly stale, not that the actual stop or start command failed.
    Will simply be retried on the next auto-stop or auto-start."""
    if not NTFY_TOPIC:
        print("notify skipped: NTFY_TOPIC is not set", file=sys.stderr)
        return
    title = "BYD Atto 3 \u2014 schedule sync failed (action itself still worked)"
    message = f"Tried to sync the car's native schedule to {window_start}\u2013{window_end} but it errored: {exc}. Will retry on the next stop/start."
    try:
        resp = requests.post(
            f"https://ntfy.sh/{NTFY_TOPIC}",
            data=message.encode("utf-8"),
            headers={"Title": title.encode("utf-8"), "Priority": "low"},
            timeout=10,
        )
        print(f"ntfy schedule-sync-failed notification sent: status={resp.status_code}")
    except Exception as notify_exc:  # noqa: BLE001
        print(f"warning: ntfy notification failed: {notify_exc}", file=sys.stderr)


async def attempt_auto_stop_async() -> None:
    """Stop charging via the schedule-window-closed trick (a zero-width
    now-now schedule) -- confirmed live to actually pause charging. It
    OVERWRITES the car's own native schedule; scheduler.py queues a
    restore (schedule_reset_at) for a safe moment afterwards."""
    config = BydConfig.from_env()
    async with BydClient(config) as client:
        vehicles = await client.get_vehicles()
        vin = vehicles[0].vin
        now_local = datetime.now(VEHICLE_TZ)
        await client.save_charging_schedule(
            vin,
            start_charge_time=now_local.replace(second=0, microsecond=0).strftime("%H:%M"),
            end_charge_time=now_local.strftime("%H:%M"),
            charge_way="s",
            enabled=True,
        )


async def attempt_auto_start_async() -> None:
    """Officially documented start_charging() -- confirmed working, and
    unaffected by whatever schedule the car currently holds."""
    config = BydConfig.from_env()
    async with BydClient(config) as client:
        vehicles = await client.get_vehicles()
        await client.start_charging(vehicles[0].vin)


async def restore_schedule_async(window_start: str, window_end: str) -> None:
    """Put the car's own scheduled-charging window back to the configured
    one. Separate from stop/start on purpose: BYD's cloud can time out on
    this specific call, and that must never look like the stop failed."""
    config = BydConfig.from_env()
    async with BydClient(config) as client:
        vehicles = await client.get_vehicles()
        await client.save_charging_schedule(
            vehicles[0].vin,
            start_charge_time=window_start,
            end_charge_time=window_end,
            charge_way="s",
            enabled=True,
        )


def notify_gave_up(action: str, pct: float | None, attempts: int) -> None:
    if not NTFY_TOPIC:
        return
    try:
        requests.post(
            f"https://ntfy.sh/{NTFY_TOPIC}",
            data=f"Sent {attempts} {action} commands and the car still hasn't responded (battery {pct}%). Pausing retries for a while \u2014 check the car/charger.".encode("utf-8"),
            headers={"Title": f"BYD Atto 3 \u2014 {action} not taking effect".encode("utf-8"), "Priority": "high"},
            timeout=10,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"warning: ntfy notification failed: {exc}", file=sys.stderr)


def pct_text(value) -> str:
    return f"{float(value):.0f}%"


def charge_started_text(location_type: str, start_pct, settings: dict) -> tuple[str, str]:
    """(title, body). At home it can say what the charge will cost, since the
    rate is known; anywhere else that would be a guess, so it doesn't."""
    title = {"home": "Charging started at home", "public": "Charging started at a public charger"}.get(
        location_type, "Charging started")
    if start_pct is None:
        return title, "Battery level not reported yet."
    limit = settings.get("auto_stop_at_pct") if settings.get("pct_limit_enabled") else None
    target = float(limit) if limit is not None and float(limit) > float(start_pct) else 100.0
    body = f"{pct_text(start_pct)} now, heading for {pct_text(target)}."
    capacity, rate = settings.get("battery_capacity_kwh"), settings.get("home_rate_per_kwh")
    if location_type == "home" and capacity and rate is not None and target > float(start_pct):
        kwh = (target - float(start_pct)) / 100.0 * float(capacity) / ASSUMED_CHARGE_EFFICIENCY
        body += f" About ${kwh * float(rate):.2f}."
    return title, body


# Average petrol medium SUV, same figure as CARS.petrol in dashboard/index.html.
PETROL_L_PER_100KM = 7.3


def drive_since_last_charge(start_pct, km_since_last_charge, before: list[dict]) -> tuple[float, float] | None:
    """(km, cost) of the driving since the last charge, or None if unknown.

    Costs the battery % actually used at the average price paid for what was
    in the battery, not at this charge's cost, which only matches the driving
    when every charge stops at the same %. `before` is the earlier closed
    sessions, oldest first. Mirrors driveSinceLastCharge in the dashboard.
    """
    if start_pct is None or km_since_last_charge is None or float(km_since_last_charge) < 10:
        return None
    before = [c for c in before if c.get("start_pct") is not None and c.get("end_pct") is not None]
    per_pct = None
    for c in before:
        lo, hi = float(c["start_pct"]), float(c["end_pct"])
        if c.get("cost") is None or hi <= lo:
            continue
        paid = float(c["cost"])
        per_pct = paid / (hi - lo) if per_pct is None else (per_pct * lo + paid) / hi
    if per_pct is None:
        return None
    used_pct = float(before[-1]["end_pct"]) - float(start_pct)
    return (float(km_since_last_charge), used_pct * per_pct) if used_pct > 0 else None


def charges_before(started_at: str) -> list[dict]:
    """Closed sessions before this one, oldest first."""
    try:
        rows = sb_get("charging_sessions", {
            "select": "start_pct,end_pct,cost", "ended_at": "not.is.null",
            "started_at": f"lt.{started_at}", "order": "started_at.desc", "limit": "60",
        })
    except Exception as exc:  # noqa: BLE001 - only decorates a notification
        print(f"warning: could not read earlier charges: {exc}", file=sys.stderr)
        return []
    return rows[::-1]


def charge_finished_text(location_type: str, start_pct, end_pct, energy_kwh, cost, rate_confirmed: bool,
                         electricity_rate, settings: dict, kwh_per_100km: float | None,
                         drive: tuple[float, float] | None = None) -> tuple[str, str]:
    """(title, body): what it cost, what it bought, and what the last drive saved on petrol."""
    limit = settings.get("auto_stop_at_pct") if settings.get("pct_limit_enabled") else None
    goal = float(limit) if limit is not None else 100.0
    if end_pct is None:
        title = "Charge finished"
    elif float(end_pct) >= goal:
        title = f"{pct_text(end_pct)} and ready to go"
    else:
        title = f"Charge finished at {pct_text(end_pct)}"

    km = float(energy_kwh) / kwh_per_100km * 100.0 if energy_kwh and kwh_per_100km else None
    first = f"${cost:.2f}" if cost is not None else "Cost unknown"
    if km and km >= 10:
        first += f" for about {km:.0f} km"
    elif start_pct is not None and end_pct is not None:
        first += f", {pct_text(start_pct)} to {pct_text(end_pct)}"
    parts = [first + "."]

    if location_type != "home" and not rate_confirmed and electricity_rate is not None and cost is not None:
        # The cost above is only as good as this guess, so ask before comparing it with anything.
        parts.append(f"Did you pay ${float(electricity_rate):.2f}/kWh? Set the real rate in the app.")
    else:
        price = settings.get("petrol_price_per_l")
        if drive and price:
            driven_km, drive_cost = drive
            saved = driven_km / 100.0 * PETROL_L_PER_100KM * float(price) - drive_cost
            if saved > 0:
                parts.append(f"You saved ${saved:.2f} on petrol over the last {driven_km:.0f} km.")
    return title, " ".join(parts)


def recent_kwh_per_100km() -> float | None:
    """What this car really uses, from recent charges and the driving between them."""
    try:
        rows = sb_get("charging_sessions", {
            "select": "energy_added_kwh,km_since_last_charge", "ended_at": "not.is.null",
            "km_since_last_charge": "not.is.null", "order": "started_at.desc", "limit": "60",
        })
    except Exception as exc:  # noqa: BLE001 - only decorates a notification
        print(f"warning: could not read recent efficiency: {exc}", file=sys.stderr)
        return None
    rows = [r for r in rows if r.get("energy_added_kwh")]
    km = sum(float(r["km_since_last_charge"]) for r in rows)
    kwh = sum(float(r["energy_added_kwh"]) for r in rows)
    return kwh / km * 100.0 if km >= 100 and kwh > 0 else None


def send_charge_notification(title: str, message: str, tag: str) -> None:
    if not NTFY_TOPIC:
        print("notify skipped: NTFY_TOPIC is not set", file=sys.stderr)
        return
    try:
        resp = requests.post(
            f"https://ntfy.sh/{NTFY_TOPIC}",
            data=message.encode("utf-8"),
            headers={"Title": title.encode("utf-8"), "Priority": "default", "Tags": tag},
            timeout=10,
        )
        print(f"ntfy notification sent: status={resp.status_code}")
    except Exception as exc:  # noqa: BLE001 - notification failure shouldn't break the poll
        print(f"warning: ntfy notification failed: {exc}", file=sys.stderr)


OUTAGE_ALERT_AFTER = timedelta(hours=2)

# Login failures BYD words as "network busy" / "service busy". They say
# nothing about the password, so they are handled like any other BYD outage.
# (1033 also means BYD changed what it accepts at login -- Dec 2026, fixed by
# pybyd 0.0.97 -- so if it persists, check for a newer pybyd first.)
BUSY_LOGIN_CODES = {"1033", "1008"}
RETRY_MIN = timedelta(minutes=3)
RETRY_MAX = timedelta(minutes=30)
AUTH_RETRY = timedelta(hours=1)


def retry_delay(last_ok: datetime | None, now: datetime) -> timedelta:
    """How long to wait after a failed poll: a quarter of the time since data
    last landed, between 3 and 30 minutes. A blip retries quickly; a long
    outage doesn't hammer BYD."""
    if last_ok is None:
        return RETRY_MAX
    return max(RETRY_MIN, min(RETRY_MAX, (now - last_ok) / 4))


def record_poll_error(message: str, prev_snapshot: dict | None, settings: dict,
                      retry_after: timedelta | None = None) -> None:
    """A whole poll failed on BYD's side. Record it where it can be seen
    (tracker_settings.last_poll_error), and send ONE notification only if
    no data has landed for OUTAGE_ALERT_AFTER -- a single flaky poll stays
    silent, but a silent multi-day blackout (confirmed live, Nov 2026)
    never happens again. Re-armed by the next successful snapshot."""
    now = datetime.now(timezone.utc)
    last_ok = parse_ts(prev_snapshot["recorded_at"]) if prev_snapshot else None
    updates: dict = {
        "last_poll_error": message[:500],
        "last_poll_error_at": now.isoformat(),
        "next_poll_at": (now + (retry_after or retry_delay(last_ok, now))).isoformat(),
        "next_poll_reason": "retrying after BYD error",
    }
    if (last_ok is not None and now - last_ok > OUTAGE_ALERT_AFTER
            and not settings.get("outage_alerted_at") and NTFY_TOPIC):
        hours = (now - last_ok).total_seconds() / 3600
        try:
            requests.post(
                f"https://ntfy.sh/{NTFY_TOPIC}",
                data=(f"No data from BYD for {hours:.0f}h. Charging sessions won't open or close until "
                      f"it recovers. Last error: {message[:200]}").encode("utf-8"),
                headers={"Title": "BYD Atto 3 — tracker not getting data".encode("utf-8"), "Priority": "default"},
                timeout=10,
            )
            updates["outage_alerted_at"] = now.isoformat()
        except Exception as exc:  # noqa: BLE001
            print(f"warning: ntfy notification failed: {exc}", file=sys.stderr)
    try:
        sb_patch("tracker_settings", "true", updates)
    except Exception as exc:  # noqa: BLE001
        print(f"warning: could not record poll error: {exc}", file=sys.stderr)


def get_tracker_settings() -> dict:
    rows = sb_get("tracker_settings", {"select": "*"})
    if not rows:
        raise RuntimeError("tracker_settings table is empty — expected exactly one row")
    return rows[0]


# "auto": read BYD's cloud only, and ask the car for a full update only when a
# charge has just started or ended (odometer and location are recorded then).
# "full": always ask the car. Set per run by the workflow's mode input.
POLL_MODE = "full" if (os.environ.get("POLL_MODE") or "auto").strip().lower() == "full" else "auto"

# A start/end time is estimated as the midpoint between the two checks that
# bracket it, but only when they are close enough for that to mean something.
MIDPOINT_MAX_GAP_MIN = 90


def midpoint_iso(earlier_iso: str, later_iso: str) -> str:
    """Halfway between two checks, e.g. the last "not charging" read and the
    first "charging" one: the real start fell somewhere between them, so the
    midpoint is the unbiased guess (noticing time is always late). A gap too
    large to say anything about (a paused tracker, an outage) falls back to
    the later time."""
    a, b = parse_ts(earlier_iso), parse_ts(later_iso)
    gap_min = (b - a).total_seconds() / 60
    if gap_min <= 0 or gap_min > MIDPOINT_MAX_GAP_MIN:
        return later_iso
    return (a + (b - a) / 2).isoformat()


def get_last_full_snapshot() -> dict | None:
    """The most recent snapshot where the car was actually asked. Source of
    the last known odometer, and of the range and realtime blob that light
    snapshots carry forward so the existing Status page keeps working."""
    rows = sb_get("vehicle_snapshots", {
        "poll_kind": "eq.full",
        "select": "recorded_at,odometer_km,range_km,battery_pct,car_reported_kwh_per_100km,raw",
        "order": "recorded_at.desc",
        "limit": "1",
    })
    return rows[0] if rows else None


def estimate_range_km(carried_range_km: float | None, carried_battery_pct: float | None, current_battery_pct: float | None) -> float | None:
    """Scales the last full poll's range by how much battery % has moved
    since then, instead of showing that stale range unchanged.

    Light polls get a fresh battery_pct every time (from the cloud read)
    but never a fresh range_km (that only comes from asking the car
    directly, on a full poll) -- so after the car is DRIVEN (which
    doesn't trigger a full poll the way a charge starting/ending does),
    the carried-forward range stays frozen at its pre-drive value while
    the displayed battery % keeps dropping, visibly wrong on screen.
    Driving isn't the only cause either: standby loss between full polls
    has the exact same effect. This doesn't require detecting *why* the
    percentages diverged, just correcting for the fact that they have.

    Not a substitute for a real reading -- just a better estimate than a
    flatly frozen number until the next full poll corrects it for real.
    """
    if carried_range_km is None or carried_battery_pct is None or current_battery_pct is None:
        return carried_range_km
    if carried_battery_pct <= 0:
        return carried_range_km
    return carried_range_km * (current_battery_pct / carried_battery_pct)


def reason_for_full_update(is_charging: bool | None, open_session: dict | None) -> str | None:
    """Whether a light check must be upgraded to asking the car, and why.

    Judged from the actual state (is a charge running? is a session open?),
    never from "did the previous snapshot differ", so a missed or half-failed
    earlier poll can't leave a charge untracked or a session unclosed.
    """
    if is_charging is None:
        return "charging state unknown"
    if is_charging and open_session is None:
        return "a charge has started: recording odometer and location"
    if not is_charging and open_session is not None:
        return "a charge has ended: recording the end odometer"
    return None


async def fetch_vehicle_state(mode: str, open_session: dict | None, last_full: dict | None) -> dict:
    config = BydConfig.from_env()
    async with BydClient(config) as client:
        vehicles = await client.get_vehicles()
        if not vehicles:
            raise RuntimeError("No vehicles returned for this BYD account")
        vin = vehicles[0].vin
        # Odometer as reported in the account's vehicle list (already
        # fetched on every poll, so free). Recorded alongside the other
        # sources until it's confirmed how fresh BYD keeps it.
        vehicle_list_km = getattr(vehicles[0], "total_mileage", None)

        # The light check: BYD's own copy of the charging state. It carries
        # everything needed to know whether the car is plugged in, charging,
        # at what power and battery %, and the time to full -- and sends no
        # request to the car (confirmed live: it flips within a minute of a
        # plug-in or unplug with nothing else asking).
        charging = await client.get_charging_status(vin)

        # "chargePower" (kW) lives in the raw response but isn't yet a typed
        # field on ChargingStatus in pyBYD 0.0.75 -- pull it out directly.
        charging_raw = charging.raw if isinstance(charging.raw, dict) else {}
        charging_power_kw = None
        raw_power = charging_raw.get("chargePower")
        if raw_power is not None:
            try:
                charging_power_kw = float(raw_power)
            except (TypeError, ValueError):
                charging_power_kw = None

        # connectState: whether the charging cable is physically plugged in,
        # distinct from is_charging (plugged in but paused/scheduled counts as
        # connected but not charging).
        connect_state = charging_raw.get("connectState")

        light_is_charging = (
            charging.charging_state == ChargingState.CHARGING.value
            if charging.charging_state is not None else None
        )

        reason = "manual full update" if mode == "full" else reason_for_full_update(light_is_charging, open_session)

        def light_payload() -> dict:
            carried = last_full or {}
            carried_raw = carried.get("raw") if isinstance(carried.get("raw"), dict) else {}
            return {
                "battery_pct": charging.soc,
                "is_charging": bool(light_is_charging),
                "charging_power_kw": charging_power_kw,
                "connect_state": connect_state,
                # Never asked of the car on a light check. Odometer and
                # location stay empty rather than carrying a stale value
                # that would look like a real reading (the standby-loss
                # calculations already skip rows without an odometer).
                "odometer_km": None,
                "latitude": None,
                "longitude": None,
                "full_hour": charging.full_hour,
                "full_minute": charging.full_minute,
                # The cloud's time-to-full IS the countdown: 928 of 1,014
                # charging snapshots have it identical to the car's own
                # remaining-time fields.
                "remaining_hours": charging.full_hour,
                "remaining_minutes": charging.full_minute,
                # Scaled from the last full update's range by how much
                # battery % has moved since then (see estimate_range_km),
                # not a flat carry-forward -- realtime_as_of says how old
                # the underlying full reading is.
                "range_km": estimate_range_km(carried.get("range_km"), carried.get("battery_pct"), charging.soc),
                "car_reported_kwh_per_100km": carried.get("car_reported_kwh_per_100km"),
                "raw": {
                    "realtime": carried_raw.get("realtime"),
                    "realtime_as_of": carried.get("recorded_at"),
                    "charging": charging.model_dump(mode="json"),
                    "vehicle_list_km": vehicle_list_km,
                },
                "poll_kind": "light",
            }

        if reason is None:
            print("light check: asked BYD's cloud only")
            return light_payload()

        print(f"asking the car for a full update: {reason}")
        # What each source returned, saved with the snapshot so it's
        # obvious which ones work (BYD switched off the realtime request
        # for this car in Nov 2026, and GPS has come back empty since).
        sources: dict = {"vehicle_list_km": vehicle_list_km}
        try:
            realtime = await client.get_vehicle_realtime(vin)
        except BydAuthenticationError:
            raise
        except BydError as exc:
            # Confirmed live (Nov 2026): code 1001 "not supported for VIN"
            # on every poll for 4.5 days, which blocked sessions from
            # closing. The light check already has plugged/charging/
            # battery %, so carry on with that plus the other sources.
            print(f"warning: realtime request failed, using other sources: {exc}", file=sys.stderr)
            realtime = None
            sources["realtime_error"] = str(exc)

        try:
            gps = await client.get_gps_info(vin)
            latitude, longitude = gps.latitude, gps.longitude
            sources["gps"] = gps.model_dump(mode="json")
        except BydAuthenticationError:
            raise
        except Exception as exc:  # noqa: BLE001 - GPS is best-effort
            print(f"warning: GPS fetch failed, continuing without it: {exc}", file=sys.stderr)
            latitude = longitude = None
            sources["gps_error"] = f"{type(exc).__name__}: {exc}"[:300]

        # Lifetime km from BYD's energy-usage report: a cloud read, not a
        # request to the car, so it should survive the realtime switch-off.
        energy_km = None
        try:
            energy = await client.get_energy_consumption(vin)
            cum = energy.cumulative_energy_consumption
            if cum is not None:
                energy_km = cum.total_mileage
                sources["energy_km"] = energy_km
                sources["energy_unit"] = cum.mileage_unit
        except BydAuthenticationError:
            raise
        except Exception as exc:  # noqa: BLE001 - best-effort
            sources["energy_error"] = f"{type(exc).__name__}: {exc}"[:300]

        if realtime is None:
            payload = light_payload()
            odometer = next((float(v) for v in (energy_km, vehicle_list_km) if v is not None and float(v) > 0), None)
            payload.update({"odometer_km": odometer, "latitude": latitude, "longitude": longitude})
            payload["raw"]["sources"] = sources
            payload["full_update_error"] = sources["realtime_error"]
            return payload

        # Prefer the dedicated charging endpoint's values; fall back to the
        # general realtime blob if a field is missing there.
        battery_pct = charging.soc if charging.soc is not None else realtime.elec_percent

        if charging.charging_state is not None:
            is_charging = charging.charging_state == ChargingState.CHARGING.value
        else:
            is_charging = realtime.charging_state == ChargingState.CHARGING

        return {
            "battery_pct": battery_pct,
            "is_charging": is_charging,
            "charging_power_kw": charging_power_kw,
            "connect_state": connect_state,
            "odometer_km": realtime.total_mileage,
            "range_km": realtime.ev_endurance,
            # Time-to-full comes from the dedicated charging endpoint (ChargingStatus),
            # not the general realtime blob -- the latter's equivalent field is
            # frequently unset (pyBYD nulls out BYD's -1 "not applicable" sentinel).
            "full_hour": charging.full_hour,
            "full_minute": charging.full_minute,
            # A genuine countdown duration (hours/minutes remaining until full).
            "remaining_hours": realtime.remaining_hours,
            "remaining_minutes": realtime.remaining_minutes,
            # Car's own reported lifetime average efficiency, for comparison against
            # our independently tracked figure (energy added vs km driven).
            "car_reported_kwh_per_100km": realtime.total_consumption_ev,
            "latitude": latitude,
            "longitude": longitude,
            "raw": {
                "realtime": realtime.model_dump(mode="json"),
                "charging": charging.model_dump(mode="json"),
                "sources": sources,
            },
            "poll_kind": "full",
        }


def get_poll_interval_minutes() -> int:
    """Reads the user-configurable poll interval from tracker_settings.
    Defaults to 5 (matching the underlying pg_cron trigger rate) if the
    setting is missing or invalid for any reason -- never let a bad
    reading here silently disable polling.
    """
    try:
        rows = sb_get("tracker_settings", {"select": "poll_interval_minutes"})
        value = rows[0].get("poll_interval_minutes") if rows else None
        return int(value) if value else 5
    except Exception as exc:  # noqa: BLE001
        print(f"warning: could not read poll_interval_minutes, defaulting to 5: {exc}", file=sys.stderr)
        return 5


def recent_standby_rate() -> float | None:
    """%/hour lost while parked (odometer unchanged, not charging) over
    the last 48h -- same isolation as the dashboard's Standby Loss."""
    cutoff = (datetime.now(timezone.utc) - timedelta(hours=48)).isoformat()
    rows = sb_get("vehicle_snapshots", {
        "recorded_at": f"gte.{cutoff}",
        "select": "recorded_at,battery_pct,odometer_km,is_charging",
        "order": "recorded_at.asc",
    })
    drop_total = hours_total = 0.0
    for a, b in zip(rows, rows[1:]):
        if a["is_charging"] or b["is_charging"]:
            continue
        if None in (a["odometer_km"], b["odometer_km"], a["battery_pct"], b["battery_pct"]):
            continue
        if float(b["odometer_km"]) != float(a["odometer_km"]):
            continue
        drop = float(a["battery_pct"]) - float(b["battery_pct"])
        if drop <= 0:
            continue
        drop_total += drop
        hours_total += (parse_ts(b["recorded_at"]) - parse_ts(a["recorded_at"])).total_seconds() / 3600
    return drop_total / hours_total if hours_total > 0 else None


def close_session(open_session: dict, ended_at: str, end_state: dict, settings: dict, last_full: dict | None) -> None:
    """Close an open charging session at ended_at, using end_state
    (a fetched state or a stored snapshot row) for the closing values."""
    start_pct = open_session["start_pct"]
    end_pct = end_state.get("battery_pct")
    pct_delta = (end_pct - start_pct) if (start_pct is not None and end_pct is not None) else None

    energy_added_kwh = integrate_energy_kwh(open_session["started_at"], ended_at)
    estimate_method = "integrated"
    if energy_added_kwh is None:
        energy_added_kwh = (
            (pct_delta / 100.0) * settings["battery_capacity_kwh"] if pct_delta is not None else None
        )
        estimate_method = "pct_estimate"

    last_closed = get_last_closed_session()
    km_since_last_charge = None
    if last_closed and last_closed.get("end_odometer_km") is not None and end_state.get("odometer_km") is not None:
        km_since_last_charge = open_session["start_odometer_km"] - last_closed["end_odometer_km"]

    start_range_km = open_session.get("start_range_km")
    end_range_km = end_state.get("range_km")
    range_added_km = (
        end_range_km - start_range_km if (start_range_km is not None and end_range_km is not None) else None
    )

    location_type = open_session.get("location_type") or "unknown"
    location_fix: dict = {}
    if location_type == "unknown":
        # No location and no power reading when it opened: decide from the
        # whole session's average speed instead.
        avg_kw = session_avg_power_kw(open_session["started_at"], ended_at)
        if home_by_speed(avg_kw):
            print(f"no location, but averaged {avg_kw:.2f} kW: counting it as home")
            location_type = "home"
            location_fix = {"location_type": "home", "location_label": LABEL_BY_SPEED}
    if location_type == "home" and settings.get("home_rate_per_kwh") is not None:
        # Time-weighted across whichever hour-of-day rate windows this
        # session actually spans (e.g. cheap 12am-6am, default rest of
        # day) -- falls back to the flat default rate automatically
        # when no windows are configured, since an empty list just
        # means every hour uses default_rate.
        raw_windows = sb_get("home_rate_windows", {"select": "start_hour,end_hour,rate_per_kwh"})
        rate_windows = [
            {"start_hour": int(w["start_hour"]), "end_hour": int(w["end_hour"]), "rate_per_kwh": float(w["rate_per_kwh"])}
            for w in raw_windows
        ]
        electricity_rate = time_weighted_rate(
            parse_ts(open_session["started_at"]), parse_ts(ended_at), float(settings["home_rate_per_kwh"]), rate_windows
        )
        rate_confirmed = True
    elif location_type == "public" and settings.get("public_rate_per_kwh") is not None:
        electricity_rate = settings["public_rate_per_kwh"]
        rate_confirmed = False  # default estimate, not a confirmed real rate
    else:
        electricity_rate = settings.get("home_rate_per_kwh")  # last-resort fallback
        rate_confirmed = False

    # Wall-side (AC) energy for home sessions with a resolved
    # charger: charger.draw_kw x duration. AC draw is flat for
    # the whole session (observed consistently -- no ramp/taper
    # like DC fast charging), so this simple form holds up. Cost
    # is billed on this when available (the generated `cost`
    # column falls back to energy_added_kwh otherwise) since
    # that's what the meter actually charges for, not what
    # reaches the battery after onboard-charger conversion loss.
    kwh_drawn = None
    charge_efficiency = None
    charger_id = detect_charger(open_session["started_at"], ended_at) if location_type == "home" else None
    if location_type == "home" and charger_id and energy_added_kwh is not None:
        chargers = sb_get("chargers", {"id": f"eq.{charger_id}", "select": "draw_kw", "limit": "1"})
        if chargers and chargers[0].get("draw_kw") is not None:
            duration_hours = (parse_ts(ended_at) - parse_ts(open_session["started_at"])).total_seconds() / 3600
            kwh_drawn = float(chargers[0]["draw_kw"]) * duration_hours
            if kwh_drawn > 0:
                charge_efficiency = energy_added_kwh / kwh_drawn

    # Same odometer sanity check as session-open: never let a
    # reading below the last known value (bad telemetry, not a
    # real odometer decrease) get stored.
    end_odo = end_state.get("odometer_km")
    prev_odo_close = last_full.get("odometer_km") if last_full else None
    if prev_odo_close is not None and (end_odo is None or float(end_odo) < float(prev_odo_close)):
        print(f"warning: odometer reading {end_odo} is implausible (last known: {prev_odo_close}), using last known value instead", file=sys.stderr)
        end_odo = prev_odo_close

    sb_patch(
        "charging_sessions",
        open_session["id"],
        {
            "ended_at": ended_at,
            "end_pct": end_pct,
            "end_odometer_km": end_odo,
            "end_range_km": end_range_km,
            "range_added_km": range_added_km,
            "energy_added_kwh": energy_added_kwh,
            "electricity_rate": electricity_rate,
            "km_since_last_charge": km_since_last_charge,
            "rate_confirmed": rate_confirmed,
            "charger_id": charger_id,
            "kwh_drawn": kwh_drawn,
            "charge_efficiency": charge_efficiency,
            **location_fix,
        },
    )
    print(
        f"charging session closed: {pct_delta}% added, "
        f"{energy_added_kwh} kWh @ {location_type} rate ({estimate_method})"
        + (f", {kwh_drawn:.2f} kWh drawn, {charge_efficiency:.0%} efficiency" if kwh_drawn is not None else "")
    )

    cost = (kwh_drawn if kwh_drawn is not None else energy_added_kwh)
    cost = cost * electricity_rate if (cost is not None and electricity_rate is not None) else None
    title, message = charge_finished_text(
        location_type, start_pct, end_pct, energy_added_kwh, cost, rate_confirmed,
        electricity_rate, settings, recent_kwh_per_100km(),
        drive_since_last_charge(start_pct, km_since_last_charge, charges_before(open_session["started_at"])),
    )
    send_charge_notification(title, message, "battery")


def main() -> None:
    # No throttle here any more: a poll only runs when the scheduler says
    # it is due (pg_cron poll_tick) or someone forced it. What to do next,
    # and when to poll again, is decided in scheduler.py.
    prev_snapshot = get_last_snapshot()
    settings = get_tracker_settings()
    open_session_before = get_open_session()
    last_full = get_last_full_snapshot()

    # Light by default (BYD's cloud only). Upgrades itself to asking the car
    # when a charge has just started or ended, or when a full update was
    # requested (POLL_MODE=full).
    try:
        state = asyncio.run(fetch_vehicle_state(POLL_MODE, open_session_before, last_full))
    except BydAuthenticationError as err:
        if str(err.code) in BUSY_LOGIN_CODES:
            print(f"BYD login busy, skipping this poll cleanly: {err}", file=sys.stderr)
            record_poll_error(str(err), prev_snapshot, settings)
            return
        # Credentials/session rejected -- not transient, needs Dan's
        # attention (expired password, locked account, etc). Let this
        # crash loudly so the Actions run fails red and is obvious, but
        # retry hourly rather than every 3 minutes.
        record_poll_error(str(err), prev_snapshot, settings, retry_after=AUTH_RETRY)
        raise
    except BydError as err:
        # Anything else from pybyd -- BYD's own cloud returning an error
        # (e.g. observed: generic code=500 "Service exception" from
        # /control/smartCharge/homePage, or the documented-transient
        # subclasses like BydServiceBusyError/BydDataUnavailableError/
        # BydRateLimitError), OR a transport-level failure (timeout,
        # dropped connection, bad response -- BydTransportError, which is
        # a *sibling* of BydApiError, not a subclass, so it has to be
        # caught here via the shared BydError base rather than
        # BydApiError alone). Either way this is BYD's servers/network,
        # not us -- log it clearly in the run's own output so it's
        # visible if anyone checks, but don't fail the run and don't
        # push a notification: a single flaky poll isn't worth waking
        # Dan up for, and the next scheduled poll just retries.
        print(f"BYD error, skipping this poll cleanly: {err}", file=sys.stderr)
        record_poll_error(str(err), prev_snapshot, settings)
        return
    now = datetime.now(timezone.utc).isoformat()
    full_update_error = state.pop("full_update_error", None)

    prev_is_charging = bool(prev_snapshot["is_charging"]) if prev_snapshot else None

    # Always record the snapshot, regardless of transition.
    # connect_state (plugged in or not) is used for the live auto-start
    # decision below and is stored as its own column.
    snapshot_fields = dict(state)
    # Plug state is its own column now (it used to live only inside the raw
    # payload). BYD sends it as a number or a numeric string; anything else
    # is stored as unknown rather than guessed.
    try:
        snapshot_fields["connect_state"] = int(state.get("connect_state"))
    except (TypeError, ValueError):
        snapshot_fields["connect_state"] = None
    sb_insert("vehicle_snapshots", {"recorded_at": now, **snapshot_fields})
    print(f"snapshot written: battery={state['battery_pct']}% charging={state['is_charging']}")
    # Data is flowing again: re-arm the outage alert. A partial failure
    # (car-side update failed, light check used) is still recorded so it
    # can be seen, but doesn't count as an outage.
    health = {"outage_alerted_at": None}
    if full_update_error:
        health.update({"last_poll_error": f"full update failed: {full_update_error}", "last_poll_error_at": now})
    try:
        sb_patch("tracker_settings", "true", health)
    except Exception as exc:  # noqa: BLE001
        print(f"warning: could not update poll health: {exc}", file=sys.stderr)

    current_is_charging = bool(state["is_charging"])
    gap_restart = False

    # Battery % went DOWN between two "charging" readings: impossible
    # within one charge, so the car was unplugged, driven and replugged
    # while polls weren't landing (confirmed live: a 4.5-day gap left one
    # session open across two separate charges, showing 115h elapsed).
    # Close the old session at its last real reading, then let the normal
    # logic below open a fresh one for the charge running now.
    if (current_is_charging and open_session_before is not None and prev_snapshot
            and prev_is_charging and state["battery_pct"] is not None
            and prev_snapshot.get("battery_pct") is not None
            and float(state["battery_pct"]) < float(prev_snapshot["battery_pct"]) - 1):
        print(f"battery dropped {prev_snapshot['battery_pct']}% -> {state['battery_pct']}% while 'charging': "
              "closing the old session and starting a new one")
        close_session(open_session_before, prev_snapshot["recorded_at"], prev_snapshot, settings, last_full)
        open_session_before = None
        gap_restart = True  # new session starts "now", not a midpoint into the gap

    # A charge is running and no session is open for it: open one. Judged
    # from the actual state rather than "did the previous snapshot say
    # not-charging", so a missed or half-failed earlier poll can't leave a
    # charge untracked.
    if current_is_charging and open_session_before is None:
        # Best estimate of when it really began: halfway between the last
        # "not charging" check and this one (noticing time is always late).
        session_started_at = (
            midpoint_iso(prev_snapshot["recorded_at"], now)
            if (prev_snapshot and not prev_is_charging and not gap_restart) else now
        )
        location_type = classify_location(state["latitude"], state["longitude"], settings)
        location_label = reverse_geocode(state["latitude"], state["longitude"])
        if location_type == "unknown" and home_by_speed(state.get("charging_power_kw")):
            # Tagged now, not just at close, so the live cost on the
            # dashboard uses the home rate instead of the public one.
            location_type, location_label = "home", LABEL_BY_SPEED
        # Odometers only ever increase. A reading at or below the
        # last known value (confirmed to happen: BYD's telemetry
        # returned 0 for total_mileage on the very first poll right
        # as the midnight auto-start fired, stuck sessions with 0 as
        # start_odometer_km) is bad data, not a real value -- fall
        # back to the last known good reading rather than storing
        # something that makes km_since_last_charge wildly negative.
        start_odo = state["odometer_km"]
        prev_odo = last_full.get("odometer_km") if last_full else None
        if prev_odo is not None and (start_odo is None or float(start_odo) < float(prev_odo)):
            print(f"warning: odometer reading {start_odo} is implausible (last known: {prev_odo}), using last known value instead", file=sys.stderr)
            start_odo = prev_odo

        # charger_id is NOT guessed here -- there's no power data to
        # go on yet at the instant a session opens. It's detected at
        # close time instead, from the session's own observed power
        # average (see detect_charger). A static "default charger"
        # flag was tried first and confirmed to go silently stale
        # the moment the physical charger in use changed -- sessions
        # kept being tagged with the old one for days after Dan had
        # actually switched to a different charger, understating
        # cost and even producing a >100% efficiency figure once.
        sb_insert(
            "charging_sessions",
            {
                "started_at": session_started_at,
                "start_pct": state["battery_pct"],
                "start_odometer_km": start_odo,
                "start_range_km": state["range_km"],
                "start_latitude": state["latitude"],
                "start_longitude": state["longitude"],
                "location_type": location_type,
                "location_label": location_label,
            },
        )
        print(f"charging session opened ({location_type})")
        send_charge_notification(*charge_started_text(location_type, state["battery_pct"], settings), "zap")

    # A charge has ended and a session is still open: close it.
    elif (not current_is_charging) and open_session_before is not None:
        open_session = open_session_before
        # Likewise the end: halfway between the last "charging" check and
        # this one -- unless polls weren't landing for a while, in which
        # case the last reading actually seen charging is the honest end
        # (a midpoint into a multi-hour gap would bill hours of charging
        # that may never have happened, since kwh_drawn = draw x duration).
        # The closing battery %/range come from that same reading, so energy
        # and duration always agree (today's % could be lower than the
        # session's start if the car was driven during the gap).
        end_state = state
        if prev_snapshot and prev_is_charging:
            gap = parse_ts(now) - parse_ts(prev_snapshot["recorded_at"])
            if gap > timedelta(minutes=30):
                ended_at, end_state = prev_snapshot["recorded_at"], prev_snapshot
            else:
                ended_at = midpoint_iso(prev_snapshot["recorded_at"], now)
        else:
            ended_at = now
        if parse_ts(ended_at) <= parse_ts(open_session["started_at"]):
            ended_at, end_state = now, state
        close_session(open_session, ended_at, end_state, settings, last_full)

    # Auto-stop: if a limit is configured and the car is currently
    # charging at or above it, attempt to stop. Checked every poll while
    # the condition holds (not just once) -- a command that doesn't take
    # effect immediately (BYD's cloud has a 1-2 min propagation delay,
    # confirmed during earlier testing) gets retried on the next poll
    # instead of silently giving up after one attempt.
    # ---- charge automation + when to poll next (all logic in scheduler.py) ----
    def _ts(v):
        return parse_ts(v) if v else None

    now_dt = parse_ts(now)
    step_settings = dict(settings)
    step_settings["manual_charge_until"] = _ts(settings.get("manual_charge_until"))
    step_settings["burst_until"] = _ts(settings.get("burst_until"))
    step_settings["fast_until"] = _ts(settings.get("fast_until"))
    ctl = {
        "last_command": settings.get("last_command"),
        "last_command_at": _ts(settings.get("last_command_at")),
        "command_attempts": settings.get("command_attempts") or 0,
        "schedule_reset_at": _ts(settings.get("schedule_reset_at")),
    }
    step_state = {
        "is_charging": current_is_charging,
        "battery_pct": state["battery_pct"],
        "charging_power_kw": state.get("charging_power_kw"),
        "plugged": state.get("connect_state") not in (None, 0, "0"),
    }

    def send_command(action: str) -> bool:
        try:
            asyncio.run(attempt_auto_start_async() if action == "start" else attempt_auto_stop_async())
            print(f"auto-{action}: command sent")
            return True
        except Exception as exc:  # noqa: BLE001
            print(f"auto-{action}: command failed: {exc}", file=sys.stderr)
            return False

    def restore_schedule(window_start: str, window_end: str) -> bool:
        try:
            asyncio.run(restore_schedule_async(window_start, window_end))
            print(f"car schedule restored to {window_start}-{window_end}")
            return True
        except Exception as exc:  # noqa: BLE001
            print(f"schedule restore failed: {exc}", file=sys.stderr)
            return False

    def notify(kind: str, **info) -> None:
        if kind == "command":
            fn = notify_auto_start if info["action"] == "start" else notify_auto_stop
            fn(info["ok"], info["pct"], info["reason"])
        elif kind == "gave_up":
            notify_gave_up(info["action"], info["pct"], info["attempts"])
        elif kind == "schedule_sync_failed":
            notify_schedule_sync_failed(info["start"], info["end"], RuntimeError("BYD did not confirm the change"))

    result = poll_step(
        now=now_dt,
        state=step_state,
        settings=step_settings,
        ctl=ctl,
        prev_recorded_at=_ts(prev_snapshot["recorded_at"]) if prev_snapshot else None,
        standby_rate_fn=recent_standby_rate,
        send_command=send_command,
        restore_schedule=restore_schedule,
        notify=notify,
    )

    new_ctl = result["ctl"]
    updates = {
        "next_poll_at": result["next_poll_at"].isoformat(),
        "next_poll_reason": result["reason"],
        "last_command": new_ctl.get("last_command"),
        "last_command_at": new_ctl["last_command_at"].isoformat() if new_ctl.get("last_command_at") else None,
        "command_attempts": new_ctl.get("command_attempts") or 0,
        "schedule_reset_at": new_ctl["schedule_reset_at"].isoformat() if new_ctl.get("schedule_reset_at") else None,
    }
    if result["clear_override"]:
        updates["manual_charge_until"] = None
    # "Start charging" was pressed: once the car is seen charging (or the
    # fast-check window has run out) the request is finished with.
    fast_until_dt = _ts(settings.get("fast_until"))
    if current_is_charging or (fast_until_dt is not None and fast_until_dt <= now_dt):
        updates["start_requested_at"] = None
        updates["fast_until"] = None
    sb_patch("tracker_settings", "true", updates)
    print(f"next poll: {updates['next_poll_at']} ({result['reason']})")


if __name__ == "__main__":
    main()
