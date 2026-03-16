#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🦞 Stock_Technicals.py (Serverless Edition - Final Fix)
Purpose: Core technical indicator engine (Vegas Tunnel, Sector RS).
Architecture: In-memory only. Loads the watchlist and sector cache from S3, computes features, and uploads snapshots back to S3.
Includes: A robust fix for yfinance MultiIndex return formats.
"""
from __future__ import annotations

import logging
import time
from datetime import datetime, timezone
import sys
import os

import numpy as np
import pandas as pd
import yfinance as yf
import pandas_ta as ta
import boto3

# Shared AWS utilities
from aws_utils import upload_dict_to_s3, download_dict_from_s3

import warnings
warnings.simplefilter(action="ignore", category=FutureWarning)

# ==========================================
# Cloud configuration
# ==========================================
AWS_REGION = os.getenv("AWS_REGION", "ap-northeast-1")
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "your-s3-bucket")
S3_TICKERS_KEY = os.getenv("S3_TICKERS_KEY", "inputs/tickers.txt")
S3_SECTOR_CACHE_KEY = os.getenv("S3_SECTOR_CACHE_KEY", "features/sector_cache.json")

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# ==========================================
# Constants and mappings
# ==========================================
MAX_STALE_DAYS    = 5
MIN_VOLUME_MEDIAN = 50_000
RETRY_THRESHOLD   = 0.15

SECTOR_ETF_MAP: dict[str, str] = {
    "Technology":             "XLK",
    "Communication Services": "XLC",
    "Energy":                 "XLE",
    "Financials":             "XLF",
    "Health Care":            "XLV",
    "Consumer Discretionary": "XLY",
    "Consumer Staples":       "XLP",
    "Industrials":            "XLI",
    "Materials":              "XLB",
    "Real Estate":            "XLRE",
    "Utilities":              "XLU"
}
ALL_SECTOR_ETFS = list(set(SECTOR_ETF_MAP.values()))

# ==========================================
# S3 I/O helpers
# ==========================================
def load_sector_cache_from_s3() -> dict:
    """Load semi-static sector classification cache from S3 (in-memory)."""
    logger.info("Loading sector classification cache from S3...")
    raw = download_dict_from_s3(S3_BUCKET_NAME, S3_SECTOR_CACHE_KEY)
    if not raw:
        logger.warning("⚠️ Sector cache not found in S3; sector RS calculations may be impacted.")
        return {}
    return {k: v for k, v in raw.items() if k != "_meta"}

def read_tickers_from_s3() -> list[str]:
    """Read watchlist tickers from S3 (replaces local txt reads)."""
    try:
        s3_client = boto3.client("s3", region_name=AWS_REGION)
        resp = s3_client.get_object(Bucket=S3_BUCKET_NAME, Key=S3_TICKERS_KEY)
        text = resp['Body'].read().decode("utf-8")
        tickers = [ln.strip().upper() for ln in text.splitlines() 
                   if ln.strip() and not ln.startswith("#")]
        logger.info(f"✅ Loaded {len(tickers)} tickers from S3.")
        return tickers
    except Exception as e:
        logger.error(f"❌ Failed to read tickers.txt from S3: {e}")
        return []

# ==========================================
# Batch download (yfinance MultiIndex compatibility)
# ==========================================
def download_batch(tickers: list[str], period: str) -> dict[str, pd.DataFrame]:
    """Core batch download; handles both single- and multi-ticker return shapes."""
    if not tickers: return {}
    yahoo_tickers = [t.replace(".", "-") for t in tickers]
    try:
        data = yf.download(
            yahoo_tickers, period=period, interval="1d", group_by="ticker",
            auto_adjust=True, progress=False, threads=True
        )
        
        results = {}
        # Multi-ticker downloads return a MultiIndex column layout.
        if isinstance(data.columns, pd.MultiIndex):
            for t in yahoo_tickers:
                if t in data.columns.get_level_values(0):
                    df_t = data[t].dropna(how="all")
                    if not df_t.empty:
                        results[t] = df_t
        else:
            # Single-ticker downloads return a flat DataFrame.
            if not data.empty and len(yahoo_tickers) == 1:
                results[yahoo_tickers] = data.dropna(how="all")
                
        return results
    except Exception as e:
        logger.error(f"⚠️ yfinance batch download error: {e}")
        return {}

def download_batch_with_retry(tickers: list[str], period: str, max_retries: int = 3) -> dict[str, pd.DataFrame]:
    """Exponential backoff retry wrapper."""
    for attempt in range(max_retries):
        result = download_batch(tickers, period)
        success_rate = len(result) / max(len(tickers), 1)
        if success_rate >= RETRY_THRESHOLD:
            return result
        
        wait_time = (2 ** attempt) + np.random.uniform(0, 2)
        logger.warning(
            f"Low batch success rate ({success_rate:.1%}); exponential backoff: retrying in "
            f"{wait_time:.1f}s ({attempt+1}/{max_retries})..."
        )
        time.sleep(wait_time)
    return result

# ==========================================
# 核心指标计算
# ==========================================
def _ensure_ohlcv(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty: return pd.DataFrame()
    df = df.copy()
    df.columns = [str(c).lower() for c in df.columns]
    needed = ["open", "high", "low", "close", "volume"]
    if not all(c in df.columns for c in needed): return pd.DataFrame()
    return df[needed].dropna(subset=["close"]).sort_index()

def _check_is_alive(df: pd.DataFrame, ticker: str) -> bool:
    if df.empty: return False
    last_date = df.index[-1]
    now = pd.Timestamp.now().normalize()
    if (now - last_date).days > MAX_STALE_DAYS: return False
    if df["volume"].tail(5).median() < MIN_VOLUME_MEDIAN: return False
    return True

def build_daily_features(d: pd.DataFrame, ticker: str) -> pd.DataFrame:
    """Compute daily features for a single ticker."""
    d = _ensure_ohlcv(d)
    if not _check_is_alive(d, ticker): return pd.DataFrame()
    
    out = pd.DataFrame(index=d.index)
    out["close"] = d["close"]
    out["volume"] = d["volume"]
    
    # Basic technical indicators
    out["sma_20"] = ta.sma(d["close"], length=20)
    out["sma_50"] = ta.sma(d["close"], length=50)
    out["sma_200"] = ta.sma(d["close"], length=200)
    
    # Volatility and momentum
    out["hv_20"] = d["close"].pct_change().rolling(20).std() * np.sqrt(252) * 100
    out["rsi_14"] = ta.rsi(d["close"], length=14)
    
    return out.dropna()

# ==========================================
# Main entry
# ==========================================
def run():
    logger.info("=" * 60)
    logger.info("🚀 Stock_Technicals Engine - Serverless Run Started")
    logger.info("=" * 60)
    
    # 1. Load dependencies into memory
    tickers = read_tickers_from_s3()
    if not tickers:
        logger.error("❌ Watchlist is empty; aborting.")
        return
        
    sector_cache = load_sector_cache_from_s3()
    
    # 2. Build download list (tickers + benchmark + sector ETFs)
    benchmark = "SPY"
    download_list = list(set(tickers + [benchmark] + ALL_SECTOR_ETFS))
    logger.info(f"Downloading OHLCV for {len(download_list)} symbols (period=2y)...")
    
    raw_data = download_batch_with_retry(download_list, period="2y")
    
    if benchmark not in raw_data:
        logger.error(f"❌ Missing benchmark data ({benchmark}); aborting.")
        return
        
    # 3. Compute per-ticker feature snapshot
    logger.info("Computing vectorized features with pandas...")
    snapshot_records = []
    
    for ticker in tickers:
        if ticker not in raw_data: continue
        
        df_features = build_daily_features(raw_data[ticker], ticker)
        if df_features.empty: continue
            
        # Take the last row as the snapshot
        latest = df_features.iloc[-1].to_dict()
        latest["ticker"] = ticker
        
        # Attach sector metadata
        sector_info = sector_cache.get(ticker, {})
        latest["sector"] = sector_info.get("sector", "N/A")
        latest["industry"] = sector_info.get("industry", "N/A")
        
        snapshot_records.append(latest)
        
    # 4. Upload to S3
    logger.info(f"✅ Done. Produced {len(snapshot_records)} valid ticker snapshots.")
    
    final_payload = {
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "total_processed": len(snapshot_records)
        },
        "technical_snapshot": snapshot_records
    }
    
    now = datetime.now()
    # Archive path
    s3_key_archive = f"datalake/features/year={now.year}/month={now.month:02d}/day={now.day:02d}/technicals.json"
    # Stable latest path (for downstream consumers)
    s3_key_latest = "datalake/features/technicals_latest.json"
    
    upload_dict_to_s3(final_payload, S3_BUCKET_NAME, s3_key_archive)
    success = upload_dict_to_s3(final_payload, S3_BUCKET_NAME, s3_key_latest)
    
    if success:
        logger.info(f"🎉 Technicals computed and uploaded -> s3://{S3_BUCKET_NAME}/{s3_key_latest}")
    else:
        logger.error("❌ Failed to upload technical snapshots to S3.")

if __name__ == "__main__":
    run()