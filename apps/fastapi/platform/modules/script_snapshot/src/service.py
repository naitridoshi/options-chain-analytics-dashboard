from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal

from libs.platform.modules.option_chain_snapshot.src import (
    normalize_interval_boundary,
)
from libs.utils.common.custom_logger.src import CustomLogger
from libs.utils.common.fyers_client.src import FyersClientService
from libs.utils.common.retry_mechanism.src import (
    async_retry,
    is_daily_rate_limit_error,
)
from libs.utils.common.runtime_store.src import RuntimeScriptSnapshotService
from libs.utils.common.script_catalog.src import ScriptCatalogService
from libs.utils.config.src.fyers import (
    FYERS_QUOTES_BATCH_SIZE,
    SCRIPTS_SNAPSHOT_INTERVAL_SECONDS,
    SNAPSHOT_MAX_RETRIES,
    SNAPSHOT_RETRY_BASE_DELAY_SECONDS,
)

log = CustomLogger("ScriptSnapshotService")
logger, listener = log.get_logger()
listener.start()


@dataclass
class ScriptSnapshotRuntimeStatus:
    is_running: bool = False
    last_run_at: str | None = None
    last_success_at: str | None = None
    last_error: str | None = None


class ScriptSnapshotService:
    _status = ScriptSnapshotRuntimeStatus()

    @classmethod
    def status(cls) -> dict:
        return asdict(cls._status)

    BATCH_SIZE = FYERS_QUOTES_BATCH_SIZE

    @classmethod
    async def save_from_quotes_map(
        cls,
        *,
        captured_at: datetime,
        quotes_map: dict[str, dict[str, Decimal | None]],
        scripts: list | None = None,
    ) -> dict:
        scripts = (
            scripts
            if scripts is not None
            else ScriptCatalogService.get_active_scripts()
        )
        matched_count = sum(
            1
            for s in scripts
            if (quotes_map.get(s.fyers_symbol) or {}).get("ltp") is not None
        )
        if not scripts or matched_count == 0 or matched_count < len(scripts) * 0.5:
            msg = (
                f"Skipping script snapshot save to preserve last valid data - "
                f"matched: {matched_count}/{len(scripts)}"
            )
            logger.error(msg)
            cls._status.last_error = msg
            return {
                "processed_scripts": len(scripts),
                "snapshots_created": 0,
                "skipped": True,
            }

        # Fallback: Redis snapshots for any symbols missing API prev_close
        needs_fallback = any(
            (quotes_map.get(s.fyers_symbol) or {}).get("prev_close") is None
            for s in scripts
            if (quotes_map.get(s.fyers_symbol) or {}).get("ltp") is not None
        )
        previous_close_map: dict[str, float | None] = {}
        if needs_fallback:
            previous_close_map = (
                await RuntimeScriptSnapshotService.get_previous_close_reference_map(
                    captured_at_utc=captured_at,
                )
            )

        snapshot_rows: list[dict] = []
        for script in scripts:
            quote = quotes_map.get(script.fyers_symbol, {})
            ltp = quote.get("ltp")
            # Primary: API prev_close_price; Fallback: Redis snapshot
            prev_close = quote.get("prev_close")
            if prev_close is None:
                prev_close_raw = previous_close_map.get(script.symbol)
                if prev_close_raw is not None:
                    prev_close = Decimal(str(prev_close_raw))
            change = None
            change_pct = None
            if ltp is not None and prev_close is not None:
                change = ltp - prev_close
                if prev_close != 0:
                    change_pct = (change / prev_close) * Decimal("100")
            snapshot_rows.append(
                {
                    "symbol": script.symbol,
                    "name": script.name,
                    "fyers_symbol": script.fyers_symbol,
                    "ltp": ltp,
                    "previous_close": prev_close,
                    "change": change,
                    "change_pct": change_pct,
                }
            )
        await RuntimeScriptSnapshotService.save_intraday_snapshot(
            captured_at=captured_at,
            script_rows=snapshot_rows,
        )
        cls._status.last_success_at = datetime.now(timezone.utc).isoformat()
        cls._status.last_error = None
        return {
            "processed_scripts": len(scripts),
            "snapshots_created": len(snapshot_rows),
        }

    @classmethod
    async def capture_for_all_active_scripts(cls) -> dict:
        cls._status.is_running = True
        cls._status.last_run_at = datetime.now(timezone.utc).isoformat()
        try:
            scripts = ScriptCatalogService.get_active_scripts()
            captured_at = normalize_interval_boundary(
                datetime.now(timezone.utc),
                interval_seconds=SCRIPTS_SNAPSHOT_INTERVAL_SECONDS,
            )

            # Batch-fetch LTP + prev_close from Fyers API (primary source)
            quotes_map: dict[str, dict[str, Decimal | None]] = {}
            fyers_symbols = [s.fyers_symbol for s in scripts]
            batches = [
                fyers_symbols[i : i + cls.BATCH_SIZE]
                for i in range(0, len(fyers_symbols), cls.BATCH_SIZE)
            ]
            failed = 0
            for batch in batches:
                try:
                    batch_quotes = await async_retry(
                        FyersClientService.fetch_quotes_batch_with_prev_close,
                        symbols=batch,
                        max_retries=SNAPSHOT_MAX_RETRIES,
                        base_delay=SNAPSHOT_RETRY_BASE_DELAY_SECONDS,
                    )
                    quotes_map.update(batch_quotes)
                except Exception as e:
                    logger.warning(
                        f"Failed to fetch batch of {len(batch)} symbols: {e}"
                    )
                    failed += len(batch)
                    if is_daily_rate_limit_error(e):
                        logger.error(
                            "FYERS daily rate limit reached; aborting remaining script batches"
                        )
                        break

            result = await cls.save_from_quotes_map(
                captured_at=captured_at,
                quotes_map=quotes_map,
                scripts=scripts,
            )
            result["failed_scripts"] = failed
            return result
        except Exception as error:
            cls._status.last_error = str(error)
            raise
        finally:
            cls._status.is_running = False

    @classmethod
    async def get_advance_decline(cls) -> dict:
        return await RuntimeScriptSnapshotService.get_latest_advance_decline()
