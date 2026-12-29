from __future__ import annotations

from datetime import date

from libs.utils.config.src.redis import REDIS_KEY_PREFIX


def _join(*parts: str) -> str:
    return ":".join((REDIS_KEY_PREFIX, *parts))


def runtime_health_key() -> str:
    return _join("health")


def live_market_lock_key() -> str:
    return _join("locks", "live-market-data")


def fyers_token_key(token_date: date) -> str:
    return _join("fyers", "token", token_date.isoformat())


def fyers_rate_limit_status_key() -> str:
    return _join("fyers", "rate-limit", "status")


def fyers_daily_api_count_key(trade_date: str) -> str:
    return _join("fyers", "api-count", trade_date)


def live_symbol_key(symbol: str) -> str:
    return _join("live", "symbol", symbol)


def live_underlying_key(instrument_symbol: str) -> str:
    return _join("live", "underlying", instrument_symbol.upper())


def live_channel_key(instrument_symbol: str) -> str:
    return _join("live", "channel", instrument_symbol.upper())


def intraday_snapshot_key(
    instrument_symbol: str, trade_date: str, interval_ts: str
) -> str:
    return _join("snapshots", instrument_symbol.upper(), trade_date, interval_ts)


def intraday_timeline_key(instrument_symbol: str, trade_date: str) -> str:
    return _join("timelines", instrument_symbol.upper(), trade_date)


def intraday_trade_dates_key(instrument_symbol: str) -> str:
    return _join("timeline-dates", instrument_symbol.upper())


def intraday_latest_snapshot_pointer_key(
    instrument_symbol: str, trade_date: str
) -> str:
    return _join("latest", instrument_symbol.upper(), trade_date)


def previous_day_final_snapshot_key(instrument_symbol: str) -> str:
    return _join("previous-day", "final", instrument_symbol.upper())


def script_intraday_snapshot_key(trade_date: str, interval_ts: str) -> str:
    return _join("scripts", "snapshots", trade_date, interval_ts)


def script_intraday_timeline_key(trade_date: str) -> str:
    return _join("scripts", "timelines", trade_date)


def script_intraday_trade_dates_key() -> str:
    return _join("scripts", "timeline-dates")


def script_intraday_latest_snapshot_pointer_key(trade_date: str) -> str:
    return _join("scripts", "latest", trade_date)


def rollover_marker_key(marker_name: str, trade_date: str) -> str:
    return _join("rollover", marker_name, trade_date)


def websocket_ticket_key(ticket_id: str) -> str:
    return _join("websocket", "ticket", ticket_id)


def live_app_status_key() -> str:
    return _join("live-app", "status")


def weekly_expiry_close_key(instrument_symbol: str) -> str:
    """Redis key for storing previous weekly expiry close spot price."""
    return _join("weekly-close", instrument_symbol.upper())


def index_intraday_snapshot_key(trade_date: str, interval_ts: str) -> str:
    return _join("indices", "snapshots", trade_date, interval_ts)


def index_intraday_timeline_key(trade_date: str) -> str:
    return _join("indices", "timelines", trade_date)


def index_intraday_trade_dates_key() -> str:
    return _join("indices", "timeline-dates")


def index_intraday_latest_snapshot_pointer_key(trade_date: str) -> str:
    return _join("indices", "latest", trade_date)


def constituent_intraday_snapshot_key(trade_date: str, interval_ts: str) -> str:
    return _join("constituents", "snapshots", trade_date, interval_ts)


def constituent_intraday_timeline_key(trade_date: str) -> str:
    return _join("constituents", "timelines", trade_date)


def constituent_intraday_trade_dates_key() -> str:
    return _join("constituents", "timeline-dates")


def constituent_intraday_latest_snapshot_pointer_key(trade_date: str) -> str:
    return _join("constituents", "latest", trade_date)
