#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🦞 Strategy_Architect.py (Serverless Edition)
Purpose: Core strategy scoring and stock selection engine (refactored from V7.2).
Architecture: In-memory only. Loads technical snapshots and macro features from S3, scores multiple strategies, and uploads the refined candidate list back to the S3 data lake.
"""
import logging
from datetime import datetime, timezone
import pandas as pd
import numpy as np
import os

# Shared AWS utilities
from aws_utils import download_dict_from_s3, upload_dict_to_s3

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# ==========================================
# Cloud configuration
# ==========================================
AWS_REGION = os.getenv("AWS_REGION", "ap-northeast-1")
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "your-s3-bucket")
S3_TECHNICALS_KEY = os.getenv("S3_TECHNICALS_KEY", "datalake/features/technicals_latest.json")
S3_MACRO_KEY = os.getenv("S3_MACRO_KEY", "datalake/macro/macro_latest.json")

# Global scoring weights (inherited from V7.2)
PARAMS = {
    "universe": {
        "price_min":  5.0,
        "price_max":  2000.0,
        "volume_min": 50_000, 
        "hv20_max":   300.0,        
    },
    "reversal": {
        "min_score":  50,
        "top_n":      20,
        "weight_rsi": 0.50,
        "weight_bb":  0.50, 
    },
    "trend": {
        "min_score":  50,
        "top_n":      20,
        "weight_ma":  0.50,
        "weight_rs":  0.50,
    }
}

# ==========================================
# Utilities and scoring functions
# ==========================================
def safe_rank(series: pd.Series, ascending: bool = True) -> pd.Series:
    """Safe percentile rank scoring."""
    return series.rank(pct=True, ascending=ascending).fillna(0) * 100.0

def base_universe_filter(df: pd.DataFrame) -> pd.DataFrame:
    """Tier-1 hard filter: remove low-quality and illiquid names."""
    p = PARAMS["universe"]
    
    # Provide defaults if fields are missing in the snapshot payload.
    close_price = df.get("close", pd.Series(10.0, index=df.index))
    volume = df.get("volume", pd.Series(100_000, index=df.index))
    hv_20 = df.get("hv_20", pd.Series(50.0, index=df.index))
    
    cond = (
        (close_price >= p["price_min"]) & 
        (close_price <= p["price_max"]) & 
        (volume >= p["volume_min"]) & 
        (hv_20 <= p["hv20_max"])
    )
    return df[cond].copy()

def calculate_scores(df: pd.DataFrame) -> pd.DataFrame:
    """Run strategy scoring (adapts to available features)."""
    # 1. Reversal strategy (lower RSI is better)
    rsi_14 = df.get("rsi_14", pd.Series(50, index=df.index))
    df["score_reversal"] = safe_rank(rsi_14, ascending=False) * PARAMS["reversal"]["weight_rsi"]
    
    # 2. Trend-following strategy (MA alignment / distance)
    sma_20 = df.get("sma_20", df["close"])
    sma_50 = df.get("sma_50", df["close"])
    sma_200 = df.get("sma_200", df["close"])
    
    # Trend strength proxy
    trend_strength = (df["close"] - sma_200) / sma_200
    df["score_trend"] = safe_rank(trend_strength, ascending=True) * PARAMS["trend"]["weight_ma"]
    
    return df

# ==========================================
# Main entry
# ==========================================
def run():
    logger.info("=" * 60)
    logger.info("🧠 Strategy_Architect Engine - Serverless Run Started")
    logger.info("=" * 60)

    # 1. Load upstream signals (technicals and macro)
    logger.info("Loading technical snapshots and macro features from S3...")
    tech_data = download_dict_from_s3(S3_BUCKET_NAME, S3_TECHNICALS_KEY)
    macro_data = download_dict_from_s3(S3_BUCKET_NAME, S3_MACRO_KEY)  # optional
    
    if not tech_data or "technical_snapshot" not in tech_data:
        logger.error("❌ Missing technical snapshots from S3; aborting strategy scoring.")
        return
        
    snapshot_records = tech_data["technical_snapshot"]
    df = pd.DataFrame(snapshot_records)
    logger.info(f"✅ Loaded cross-sectional features for {len(df)} tickers.")
    
    # 2. Tier-1 filter (liquidity and extremes)
    df_filtered = base_universe_filter(df)
    logger.info(f"🛡️ Universe filter complete; {len(df_filtered)} tickers remain.")
    
    if df_filtered.empty:
        logger.warning("No tickers passed the base universe filter.")
        return

    # 3. Score strategies
    logger.info("⚙️ Running vectorized multi-strategy scoring...")
    df_scored = calculate_scores(df_filtered)
    
    # 4. Select winners per strategy
    final_candidates = []
    
    # -- 提取 Reversal 策略 Top N --
    rev_min = PARAMS["reversal"]["min_score"]
    rev_top = PARAMS["reversal"]["top_n"]
    df_rev = df_scored[df_scored["score_reversal"] >= rev_min].sort_values("score_reversal", ascending=False).head(rev_top)
    for _, row in df_rev.iterrows():
        final_candidates.append({
            "ticker": row["ticker"],
            "strategy": "Reversal",
            "score": round(row["score_reversal"], 1),
            "close": round(row.get("close", 0), 2),
            "sector": row.get("sector", "N/A")
        })
        
    # -- 提取 Trend 策略 Top N --
    trend_min = PARAMS["trend"]["min_score"]
    trend_top = PARAMS["trend"]["top_n"]
    df_trend = df_scored[df_scored["score_trend"] >= trend_min].sort_values("score_trend", ascending=False).head(trend_top)
    for _, row in df_trend.iterrows():
        final_candidates.append({
            "ticker": row["ticker"],
            "strategy": "Trend",
            "score": round(row["score_trend"], 1),
            "close": round(row.get("close", 0), 2),
            "sector": row.get("sector", "N/A")
        })
        
    # 5. Upload refined candidates
    logger.info(f"🏆 Scoring complete. Selected {len(final_candidates)} winner signals.")
    
    payload = {
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "total_candidates": len(final_candidates),
            "universe_size": len(df)
        },
        "refined_candidates": final_candidates
    }
    
    now = datetime.now()
    s3_key_archive = f"datalake/screens/year={now.year}/month={now.month:02d}/day={now.day:02d}/screen_results.json"
    s3_key_latest = "datalake/screens/screen_results_latest.json"
    
    upload_dict_to_s3(payload, S3_BUCKET_NAME, s3_key_archive)
    success = upload_dict_to_s3(payload, S3_BUCKET_NAME, s3_key_latest)
    
    if success:
        logger.info(f"🎉 Completed. Candidate list uploaded -> s3://{S3_BUCKET_NAME}/{s3_key_latest}")
    else:
        logger.error("❌ Failed to upload results to S3.")

if __name__ == "__main__":
    run()