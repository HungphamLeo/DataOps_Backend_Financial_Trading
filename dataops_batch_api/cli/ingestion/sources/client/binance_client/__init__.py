"""Public API for the Binance Spot client package."""

from cli.ingestion.sources.client.binance_client.binance_client import BinanceSpotClient

# Backward-compatible alias retained for older call sites.
BinanceRestClient = BinanceSpotClient

__all__ = ["BinanceSpotClient", "BinanceRestClient"]
