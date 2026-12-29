import asyncio
import os
from collections import deque
from datetime import datetime, timezone
from decimal import Decimal
from time import monotonic
from zoneinfo import ZoneInfo

import httpx
from fyers_apiv3 import fyersModel

from libs.utils.common.custom_logger.src import CustomLogger
from libs.utils.common.fyers_client.src.helpers import sha256_hexdigest
from libs.utils.common.retry_mechanism.src import (
    is_daily_rate_limit_error,
    is_rate_limit_error,
    parse_fyers_error_code,
)
from libs.utils.common.runtime_store.src import RuntimeTokenService
from libs.utils.config.src.fyers import (
    FYERS_APP_ID,
    FYERS_LOG_PATH,
    FYERS_MAX_REQUESTS_PER_DAY,
    FYERS_MAX_REQUESTS_PER_MINUTE,
    FYERS_MAX_REQUESTS_PER_SECOND,
    FYERS_RATE_LIMIT_ALERT_WINDOW_SECONDS,
    FYERS_REDIRECT_URI,
    FYERS_SECRET_KEY,
)
from libs.utils.db.redis.src import RedisFyersRateLimitStore

IST = ZoneInfo("Asia/Kolkata")
log = CustomLogger("FyersClientService")
logger, listener = log.get_logger()
listener.start()


def _detect_rate_limit_scope(message: str) -> str:
    msg = message.lower()
    if any(
        k in msg
        for k in (
            "requests/day",
            "request/day",
            "per day",
            "daily limit",
            "limit for the day",
            "limit for today",
            "day limit",
        )
    ):
        return "day"
    if any(k in msg for k in ("requests/minute", "request/minute", "per minute")):
        return "minute"
    if any(k in msg for k in ("requests/second", "request/second", "per second")):
        return "second"
    return "unknown"


class FyersClientService:
    API_BASE = "https://api-t1.fyers.in"

    _rate_limit_lock: asyncio.Lock | None = None
    _rate_limit_lock_loop: asyncio.AbstractEventLoop | None = None
    _request_timestamps: deque[float] = deque()
    _daily_prev_close_cache: dict[tuple[str, str], Decimal] = {}

    @classmethod
    def _today_ist_str(cls) -> str:
        return datetime.now(IST).date().isoformat()

    @classmethod
    def _get_rate_limit_lock(cls) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if cls._rate_limit_lock is None or cls._rate_limit_lock_loop is not loop:
            cls._rate_limit_lock = asyncio.Lock()
            cls._rate_limit_lock_loop = loop
        return cls._rate_limit_lock

    @classmethod
    async def _acquire_rate_limit_slot(cls) -> None:
        """Throttle outgoing FYERS REST requests to stay within per-sec & per-min plan limits."""
        lock = cls._get_rate_limit_lock()
        async with lock:
            while True:
                now = monotonic()
                # Drop timestamps older than 60s
                while (
                    cls._request_timestamps and now - cls._request_timestamps[0] >= 60.0
                ):
                    cls._request_timestamps.popleft()

                wait_for = 0.0
                # Check per-minute window
                if len(cls._request_timestamps) >= FYERS_MAX_REQUESTS_PER_MINUTE:
                    wait_for = max(
                        wait_for, 60.0 - (now - cls._request_timestamps[0]) + 0.05
                    )

                # Check per-second window
                sec_cutoff = now - 1.0
                sec_timestamps = [t for t in cls._request_timestamps if t > sec_cutoff]
                if len(sec_timestamps) >= FYERS_MAX_REQUESTS_PER_SECOND:
                    wait_for = max(wait_for, 1.0 - (now - sec_timestamps[0]) + 0.05)

                if wait_for <= 0.0:
                    cls._request_timestamps.append(now)
                    return

                await asyncio.sleep(wait_for)

    @classmethod
    async def _record_api_call(cls) -> None:
        try:
            await RedisFyersRateLimitStore.increment_api_count(cls._today_ist_str())
        except Exception as error:
            logger.debug(f"Failed to increment FYERS daily API count: {error}")

    @classmethod
    async def _check_and_record_rate_limit(
        cls, response: dict, *, api_path: str
    ) -> None:
        if not isinstance(response, dict) or response.get("s") != "error":
            return
        err_text = str(response)
        err_code = parse_fyers_error_code(ValueError(err_text))
        if not (
            is_rate_limit_error(ValueError(err_text), err_code)
            or is_daily_rate_limit_error(ValueError(err_text), err_code)
        ):
            return

        err_msg = str(response.get("message") or response.get("errmsg") or err_text)
        scope = _detect_rate_limit_scope(err_msg)
        logger.warning(
            f"FYERS rate limit hit - api: {api_path} - code: {err_code} - scope: {scope} - message: {err_msg}"
        )
        try:
            await RedisFyersRateLimitStore.record_rate_limit_hit(
                trade_date=cls._today_ist_str(),
                error_code=err_code,
                error_message=err_msg,
                scope=scope,
                api_path=api_path,
                daily_limit=FYERS_MAX_REQUESTS_PER_DAY,
            )
        except Exception as error:
            logger.debug(f"Failed to record FYERS rate limit hit in Redis: {error}")

    @classmethod
    async def get_rate_limit_status(cls) -> dict:
        return await RedisFyersRateLimitStore.get_status(
            trade_date=cls._today_ist_str(),
            daily_limit=FYERS_MAX_REQUESTS_PER_DAY,
            alert_window_seconds=FYERS_RATE_LIMIT_ALERT_WINDOW_SECONDS,
        )

    @classmethod
    async def get_cached_prev_close(cls, *, symbol: str) -> Decimal | None:
        """Return official prev_close_price cached once per trading day per symbol."""
        today = cls._today_ist_str()
        cache_key = (today, symbol)
        cached = cls._daily_prev_close_cache.get(cache_key)
        if cached is not None and cached != 0:
            return cached

        # Prune stale previous-day entries
        stale_keys = [k for k in cls._daily_prev_close_cache if k[0] != today]
        for k in stale_keys:
            cls._daily_prev_close_cache.pop(k, None)

        quotes_map = await cls.fetch_quotes_batch_with_prev_close(symbols=[symbol])
        quote = quotes_map.get(symbol) or {}
        prev_close = quote.get("prev_close")
        if prev_close is not None and prev_close != 0:
            cls._daily_prev_close_cache[cache_key] = prev_close
            return prev_close
        return None

    @classmethod
    async def get_valid_access_token(cls) -> str:
        token = await RuntimeTokenService.get_today_token()
        if token and token.access_token:
            return token.access_token
        raise ValueError(
            "FYERS token for today is missing. Complete login flow via /api/v1/fyers/login."
        )

    @classmethod
    def get_login_url(cls) -> str:
        session = fyersModel.SessionModel(
            client_id=FYERS_APP_ID,
            secret_key=FYERS_SECRET_KEY,
            redirect_uri=FYERS_REDIRECT_URI,
            response_type="code",
            grant_type="authorization_code",
        )
        return session.generate_authcode()

    @classmethod
    async def exchange_auth_code_and_store(cls, auth_code: str) -> str:
        access_token = await cls._validate_auth_code(auth_code)
        await RuntimeTokenService.upsert_today_token(
            access_token=access_token,
            expires_at=datetime.now(timezone.utc),
        )
        logger.info("FYERS access token stored for today")
        return access_token

    @classmethod
    async def get_today_token_status(cls) -> dict:
        return (await RuntimeTokenService.get_today_token_status()).__dict__

    @classmethod
    async def fetch_option_chain(
        cls,
        *,
        symbol: str,
        strike_count: int,
        timestamp: int | None = None,
    ) -> dict:
        access_token = await cls.get_valid_access_token()
        os.makedirs(FYERS_LOG_PATH, exist_ok=True)

        model = fyersModel.FyersModel(
            client_id=FYERS_APP_ID,
            token=access_token,
            is_async=False,
            log_path=FYERS_LOG_PATH,
        )
        payload = {
            "symbol": symbol,
            "strikecount": strike_count,
        }
        if timestamp:
            payload["timestamp"] = timestamp

        await cls._acquire_rate_limit_slot()
        await cls._record_api_call()
        response = await asyncio.to_thread(model.optionchain, payload)
        if not isinstance(response, dict):
            raise ValueError("FYERS optionchain response is not a dictionary")
        if response.get("s") == "error":
            await cls._check_and_record_rate_limit(response, api_path="/optionchain")
            raise ValueError(f"FYERS optionchain failed: {response}")
        return response

    @classmethod
    def _extract_quote_ltp(cls, response: dict) -> Decimal:
        data = response.get("d") or response.get("data") or response
        rows = []
        if isinstance(data, list):
            rows = data
        elif isinstance(data, dict):
            rows = data.get("d") or data.get("data") or data.get("quotes") or [data]

        if not isinstance(rows, list) or not rows:
            raise ValueError(f"Unable to parse FYERS quote response: {response}")

        payload = rows[0]
        values = payload.get("v") if isinstance(payload, dict) else None
        if not isinstance(values, dict):
            values = payload if isinstance(payload, dict) else {}

        # Check for error status within the values object
        if isinstance(values, dict) and values.get("s") == "error":
            error_msg = values.get("errmsg", "Unknown error")
            error_code = values.get("code", "N/A")
            raise ValueError(
                f"FYERS quote API error ({error_code}): {error_msg} - {response}"
            )

        ltp = values.get("lp") or values.get("ltp") or values.get("last_price")
        if ltp is None:
            raise ValueError(f"FYERS quote response missing ltp: {response}")
        return Decimal(str(ltp))

    @classmethod
    async def fetch_quote(cls, *, symbol: str) -> Decimal:
        access_token = await cls.get_valid_access_token()
        os.makedirs(FYERS_LOG_PATH, exist_ok=True)
        model = fyersModel.FyersModel(
            client_id=FYERS_APP_ID,
            token=access_token,
            is_async=False,
            log_path=FYERS_LOG_PATH,
        )
        # FYERS quotes API expects format like: NSE:SBIN-EQ
        payload = {"symbols": symbol}
        await cls._acquire_rate_limit_slot()
        await cls._record_api_call()
        response = await asyncio.to_thread(model.quotes, payload)
        if not isinstance(response, dict):
            raise ValueError("FYERS quotes response is not a dictionary")
        if response.get("s") == "error":
            await cls._check_and_record_rate_limit(response, api_path="/quotes")
            raise ValueError(f"FYERS quotes failed: {response}")
        return cls._extract_quote_ltp(response)

    @classmethod
    def _extract_batch_ltps(
        cls, response: dict, requested_symbols: list[str]
    ) -> dict[str, Decimal]:
        """Parse a multi-symbol Fyers quotes response into {fyers_symbol: ltp}."""
        data = response.get("d") or response.get("data") or response
        rows: list[dict] = []
        if isinstance(data, list):
            rows = data
        elif isinstance(data, dict):
            rows = data.get("d") or data.get("data") or data.get("quotes") or [data]

        result: dict[str, Decimal | None] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            # Skip individual symbol errors within batch (e.g. invalid symbol)
            if row.get("s") == "error":
                continue
            # Symbol is in the "n" field at the top level of each Fyers quote item
            symbol = row.get("n")
            if not symbol:
                continue
            # Values are in the "v" sub-dict
            values = row.get("v")
            if not isinstance(values, dict):
                values = row
            ltp = values.get("lp") or values.get("ltp") or values.get("last_price")
            result[symbol] = Decimal(str(ltp)) if ltp is not None else None

        # Map requested symbols to results
        mapped: dict[str, Decimal] = {}
        for sym in requested_symbols:
            ltp = result.get(sym)
            if ltp is not None:
                mapped[sym] = ltp
        return mapped

    @classmethod
    async def fetch_quotes_batch(cls, *, symbols: list[str]) -> dict[str, Decimal]:
        """Fetch LTP for multiple symbols in a single Fyers quotes API call."""
        if not symbols:
            return {}
        access_token = await cls.get_valid_access_token()
        os.makedirs(FYERS_LOG_PATH, exist_ok=True)
        model = fyersModel.FyersModel(
            client_id=FYERS_APP_ID,
            token=access_token,
            is_async=False,
            log_path=FYERS_LOG_PATH,
        )
        payload = {"symbols": ",".join(symbols)}
        await cls._acquire_rate_limit_slot()
        await cls._record_api_call()
        response = await asyncio.to_thread(model.quotes, payload)
        if not isinstance(response, dict):
            raise ValueError("FYERS quotes response is not a dictionary")
        if response.get("s") == "error":
            await cls._check_and_record_rate_limit(response, api_path="/quotes")
            raise ValueError(f"FYERS quotes failed: {response}")
        return cls._extract_batch_ltps(response, symbols)

    @classmethod
    def _extract_batch_with_prev_close(
        cls, response: dict, requested_symbols: list[str]
    ) -> dict[str, dict[str, Decimal | None]]:
        """Parse Fyers quotes response into {fyers_symbol: {"ltp": Decimal, "prev_close": Decimal | None}}."""
        data = response.get("d") or response.get("data") or response
        rows: list[dict] = []
        if isinstance(data, list):
            rows = data
        elif isinstance(data, dict):
            rows = data.get("d") or data.get("data") or data.get("quotes") or [data]

        result: dict[str, dict[str, Decimal | None]] = {}
        for row in rows:
            if not isinstance(row, dict):
                continue
            if row.get("s") == "error":
                continue
            symbol = row.get("n")
            if not symbol:
                continue
            values = row.get("v")
            if not isinstance(values, dict):
                values = row
            ltp = values.get("lp") or values.get("ltp") or values.get("last_price")
            prev_close = values.get("prev_close_price")
            result[symbol] = {
                "ltp": Decimal(str(ltp)) if ltp is not None else None,
                "prev_close": Decimal(str(prev_close))
                if prev_close is not None
                else None,
            }

        mapped: dict[str, dict[str, Decimal | None]] = {}
        for sym in requested_symbols:
            quote = result.get(sym)
            if quote and quote.get("ltp") is not None:
                mapped[sym] = quote
        return mapped

    @classmethod
    async def fetch_quotes_batch_with_prev_close(
        cls, *, symbols: list[str]
    ) -> dict[str, dict[str, Decimal | None]]:
        """Fetch LTP and prev_close_price for multiple symbols in a single Fyers quotes API call."""
        if not symbols:
            return {}
        access_token = await cls.get_valid_access_token()
        os.makedirs(FYERS_LOG_PATH, exist_ok=True)
        model = fyersModel.FyersModel(
            client_id=FYERS_APP_ID,
            token=access_token,
            is_async=False,
            log_path=FYERS_LOG_PATH,
        )
        payload = {"symbols": ",".join(symbols)}
        await cls._acquire_rate_limit_slot()
        await cls._record_api_call()
        response = await asyncio.to_thread(model.quotes, payload)
        if not isinstance(response, dict):
            raise ValueError("FYERS quotes response is not a dictionary")
        if response.get("s") == "error":
            await cls._check_and_record_rate_limit(response, api_path="/quotes")
            raise ValueError(f"FYERS quotes failed: {response}")
        return cls._extract_batch_with_prev_close(response, symbols)

    @classmethod
    async def _validate_auth_code(cls, auth_code: str) -> str:
        app_id_hash = sha256_hexdigest(f"{FYERS_APP_ID}:{FYERS_SECRET_KEY}")
        async with httpx.AsyncClient(timeout=30) as client:
            response = await client.post(
                f"{cls.API_BASE}/api/v3/validate-authcode",
                json={
                    "grant_type": "authorization_code",
                    "appIdHash": app_id_hash,
                    "code": auth_code,
                },
            )

        if response.is_error:
            raise ValueError(
                f"FYERS validate-authcode failed ({response.status_code}): {response.text}"
            )

        payload = response.json()
        access_token = payload.get("access_token") or payload.get("data", {}).get(
            "access_token"
        )
        if not access_token:
            raise ValueError(
                f"FYERS validate-authcode returned no access_token: {payload}"
            )
        return access_token
