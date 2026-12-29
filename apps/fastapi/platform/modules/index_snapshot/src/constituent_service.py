from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from decimal import Decimal

from apps.fastapi.platform.modules.index_snapshot.src.service import (
    IndexSnapshotService,
)
from apps.fastapi.platform.modules.script_snapshot.src.service import (
    ScriptSnapshotService,
)
from libs.platform.modules.option_chain_snapshot.src import (
    normalize_interval_boundary,
)
from libs.utils.common.custom_logger.src import CustomLogger
from libs.utils.common.fyers_client.src import FyersClientService
from libs.utils.common.index_catalog.src import IndexCatalogService
from libs.utils.common.index_constituent_catalog.src import (
    IndexConstituentCatalogService,
)
from libs.utils.common.retry_mechanism.src import (
    async_retry,
    is_daily_rate_limit_error,
)
from libs.utils.common.runtime_store.src import RuntimeConstituentService
from libs.utils.common.script_catalog.src import ScriptCatalogService
from libs.utils.config.src.fyers import (
    FYERS_QUOTES_BATCH_SIZE,
    SCRIPTS_SNAPSHOT_INTERVAL_SECONDS,
    SNAPSHOT_MAX_RETRIES,
    SNAPSHOT_RETRY_BASE_DELAY_SECONDS,
)

log = CustomLogger("ConstituentSnapshotService")
logger, listener = log.get_logger()
listener.start()


@dataclass
class ConstituentSnapshotRuntimeStatus:
    is_running: bool = False
    last_run_at: str | None = None
    last_success_at: str | None = None
    last_error: str | None = None


class ConstituentSnapshotService:
    _status = ConstituentSnapshotRuntimeStatus()

    @classmethod
    def status(cls) -> dict:
        return asdict(cls._status)

    BATCH_SIZE = FYERS_QUOTES_BATCH_SIZE

    @classmethod
    async def _fetch_quotes_sequentially(
        cls, fyers_symbols: list[str]
    ) -> tuple[dict[str, dict[str, Decimal | None]], int]:
        """Fetch quotes in sequential batches of up to 50 symbols under FyersClientService rate limit."""
        unique_symbols = list(dict.fromkeys(sym for sym in fyers_symbols if sym))
        batches = [
            unique_symbols[i : i + cls.BATCH_SIZE]
            for i in range(0, len(unique_symbols), cls.BATCH_SIZE)
        ]
        quotes_map: dict[str, dict[str, Decimal | None]] = {}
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
                logger.warning(f"Failed to fetch batch of {len(batch)} symbols: {e}")
                failed += len(batch)
                if is_daily_rate_limit_error(e):
                    logger.error(
                        "FYERS daily rate limit reached; aborting remaining quote batches"
                    )
                    break
        return quotes_map, failed

    @classmethod
    async def _save_constituents_from_quotes_map(
        cls,
        *,
        captured_at: datetime,
        constituents: list,
        quotes_map: dict[str, dict[str, Decimal | None]],
    ) -> dict:
        matched_count = sum(
            1
            for c in constituents
            if (quotes_map.get(c.fyers_symbol) or {}).get("ltp") is not None
        )
        if (
            not constituents
            or matched_count == 0
            or matched_count < len(constituents) * 0.5
        ):
            msg = (
                f"Skipping constituent snapshot save to preserve last valid data - "
                f"matched: {matched_count}/{len(constituents)}"
            )
            logger.error(msg)
            cls._status.last_error = msg
            return {
                "processed_constituents": len(constituents),
                "snapshots_created": 0,
                "skipped": True,
            }

        # Fallback: Redis snapshots for any symbols missing API prev_close
        needs_fallback = any(
            (quotes_map.get(c.fyers_symbol) or {}).get("prev_close") is None
            for c in constituents
            if (quotes_map.get(c.fyers_symbol) or {}).get("ltp") is not None
        )
        previous_close_map: dict[str, float | None] = {}
        if needs_fallback:
            previous_close_map = (
                await RuntimeConstituentService.get_previous_close_reference_map(
                    captured_at_utc=captured_at,
                )
            )

        snapshot_rows: list[dict] = []
        for constituent in constituents:
            quote = quotes_map.get(constituent.fyers_symbol, {})
            ltp = quote.get("ltp")
            # Primary: API prev_close_price; Fallback: Redis snapshot
            prev_close = quote.get("prev_close")
            if prev_close is None:
                prev_close_raw = previous_close_map.get(constituent.symbol)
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
                    "symbol": constituent.symbol,
                    "name": constituent.name,
                    "fyers_symbol": constituent.fyers_symbol,
                    "ltp": ltp,
                    "previous_close": prev_close,
                    "change": change,
                    "change_pct": change_pct,
                }
            )

        await RuntimeConstituentService.save_intraday_snapshot(
            captured_at=captured_at,
            script_rows=snapshot_rows,
        )

        cls._status.last_success_at = datetime.now(timezone.utc).isoformat()
        cls._status.last_error = None
        return {
            "processed_constituents": len(constituents),
            "snapshots_created": len(snapshot_rows),
        }

    @classmethod
    async def capture_for_all_constituents(cls) -> dict:
        cls._status.is_running = True
        cls._status.last_run_at = datetime.now(timezone.utc).isoformat()
        try:
            constituents = IndexConstituentCatalogService.get_all_unique_constituents()
            captured_at = normalize_interval_boundary(
                datetime.now(timezone.utc),
                interval_seconds=SCRIPTS_SNAPSHOT_INTERVAL_SECONDS,
            )
            quotes_map, failed = await cls._fetch_quotes_sequentially(
                [c.fyers_symbol for c in constituents]
            )
            result = await cls._save_constituents_from_quotes_map(
                captured_at=captured_at,
                constituents=constituents,
                quotes_map=quotes_map,
            )
            result["failed_constituents"] = failed
            return result
        except Exception as error:
            cls._status.last_error = str(error)
            raise
        finally:
            cls._status.is_running = False

    @classmethod
    async def capture_all_market_quotes(cls) -> dict:
        """Unified single fetch for all unique constituents, F&O scripts, and indices.

        Eliminates duplicate /quotes API calls across ScriptSnapshot, IndexSnapshot,
        and ConstituentSnapshot schedulers (cuts 29 calls/cycle down to 16 calls/cycle).
        """
        cls._status.is_running = True
        cls._status.last_run_at = datetime.now(timezone.utc).isoformat()
        try:
            constituents = IndexConstituentCatalogService.get_all_unique_constituents()
            scripts = ScriptCatalogService.get_active_scripts()
            indices = IndexCatalogService.get_active_indices()
            captured_at = normalize_interval_boundary(
                datetime.now(timezone.utc),
                interval_seconds=SCRIPTS_SNAPSHOT_INTERVAL_SECONDS,
            )

            all_symbols = (
                [c.fyers_symbol for c in constituents]
                + [s.fyers_symbol for s in scripts]
                + [idx.fyers_symbol for idx in indices]
            )
            quotes_map, failed = await cls._fetch_quotes_sequentially(all_symbols)

            const_res = await cls._save_constituents_from_quotes_map(
                captured_at=captured_at,
                constituents=constituents,
                quotes_map=quotes_map,
            )
            script_res = await ScriptSnapshotService.save_from_quotes_map(
                captured_at=captured_at,
                quotes_map=quotes_map,
                scripts=scripts,
            )
            index_res = await IndexSnapshotService.save_from_quotes_map(
                captured_at=captured_at,
                quotes_map=quotes_map,
                indices=indices,
            )

            return {
                "processed_constituents": const_res.get("processed_constituents", 0),
                "snapshots_created": const_res.get("snapshots_created", 0),
                "scripts_saved": script_res.get("snapshots_created", 0),
                "indices_saved": index_res.get("snapshots_created", 0),
                "failed_symbols": failed,
            }
        except Exception as error:
            cls._status.last_error = str(error)
            raise
        finally:
            cls._status.is_running = False

    @classmethod
    async def get_constituents_for_index(cls, index_name: str) -> dict:
        return await RuntimeConstituentService.get_constituents_for_index(index_name)
