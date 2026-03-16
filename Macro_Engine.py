#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🦞 Macro_Engine.py (Serverless Edition)
Purpose: Combine high-frequency macro signals (Skynet) and low-frequency fundamentals (Slow) to compute a Merrill-style cycle quadrant.
Architecture: In-memory only. Pulls the FRED API key from AWS SSM and writes results directly to an S3 data lake.
Merged from: legacy Macro_Skynet.py + legacy Macro_Slow.py
"""

import io
import json
import logging
import urllib.request
from datetime import datetime, timezone
import os

import numpy as np
import pandas as pd
import yfinance as yf

# Shared AWS utilities
from aws_utils import get_ssm_parameter, upload_dict_to_s3, download_dict_from_s3

# ==========================================
# Cloud configuration (from latest notes)
# ==========================================
AWS_REGION = os.getenv("AWS_REGION", "ap-northeast-1")
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "your-s3-bucket")
SSM_FRED_KEY_PATH = os.getenv("SSM_FRED_KEY_PATH", "/quant/fred-api-key")

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# ==========================================
# Indicator definitions (keep logic unchanged)
# ==========================================
FRED_FAST_CODES = {
    "Fed_Assets": "WALCL", "TGA": "WTREGEN", "RRP": "RRPONTSYD",
    "Real_Yield_10Y": "DFII10", "Nominal_10Y": "DGS10", "Yield_Curve_10Y2Y": "T10Y2Y"
}

GROWTH_INDICATORS = [
    ("Payrolls (Nonfarm Payrolls)", "PAYEMS", "yoy", False),
    ("IndPro (Industrial Production)", "INDPRO", "yoy", False),
    ("Retail (Retail Sales)", "MRTSSM44X72USS", "yoy", False),
    ("Unemployment (Unemployment Rate)", "UNRATE", "level", True),
    ("ISM_Mfg (Manufacturing PMI)", "NAPM", "level", False),
]

INFLATION_INDICATORS = [
    ("CPI_Core (Core CPI)", "CPILFESL", "yoy", False),
    ("PCE_Core (Core PCE)", "PCEPILFE", "yoy", False),
    ("Wages (Hourly Earnings)", "CES0500000003", "yoy", False),
    ("Breakeven_10Y (10Y Breakeven)", "T10YIE", "level", False),
]

YF_MACRO_CODES = {
    "SPY": "S&P 500", "QQQ": "Nasdaq 100", "TLT": "20Y Treasury", 
    "GLD": "Gold", "CL=F": "WTI Crude Oil", "BTC-USD": "Bitcoin", "^VIX": "VIX"
}

# ==========================================
# 核心数据拉取函数
# ==========================================
def get_fred_series(code: str, api_key: str) -> pd.Series | None:
    """Low-level FRED series fetcher."""
    url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id={code}&api_key={api_key}"
    try:
        with urllib.request.urlopen(url, timeout=15) as resp:
            df = pd.read_csv(io.StringIO(resp.read().decode("utf-8")), index_col=0, parse_dates=True)
            return pd.to_numeric(df.sort_index().iloc[:, 0], errors="coerce").dropna()
    except Exception as e:
        logger.error(f"❌ Failed to fetch FRED series [{code}]: {e}")
        return None

def fetch_macro_fundamentals(api_key: str) -> tuple[dict, float, float]:
    """Fetch low-frequency fundamentals and compute Z-scores and the cycle quadrant."""
    logger.info("Fetching low-frequency FRED fundamentals (Growth & Inflation)...")
    fundamentals = {}
    
    def process_group(indicators):
        z_scores = []
        for name, code, mode, invert in indicators:
            s = get_fred_series(code, api_key)
            if s is None or len(s) < 24: continue
            
            # Simplified Z-score (keep original logic)
            window = 60 if mode == "level" else 12
            s_pct = s.pct_change(periods=12) * 100 if mode == "yoy" else s
            s_pct = s_pct.dropna()
            if len(s_pct) < window: continue
            
            recent_val = s_pct.iloc[-1]
            roll_mean = s_pct.iloc[-window:].mean()
            roll_std = s_pct.iloc[-window:].std()
            z = (recent_val - roll_mean) / (roll_std + 1e-9)
            if invert: z = -z
            
            fundamentals[name] = {"value": round(float(recent_val), 2), "z_score": round(float(z), 2)}
            z_scores.append(z)
        return np.mean(z_scores) if z_scores else 0.0

    growth_z = process_group(GROWTH_INDICATORS)
    infl_z = process_group(INFLATION_INDICATORS)
    
    return fundamentals, float(growth_z), float(infl_z)

def determine_cycle_quadrant(growth_z: float, inflation_z: float) -> dict:
    """Compute the macro cycle quadrant (Merrill-style)."""
    g, i = growth_z, inflation_z
    if   g >  0.5 and i <=  0.5: phase, note = "Goldilocks", "Strong growth, benign inflation"
    elif g >  0.5 and i >   0.5: phase, note = "Overheating", "Growth and inflation accelerating"
    elif g <= 0.5 and i >   0.5: phase, note = "Stagflation", "Slowing growth with persistent inflation"
    elif g < -0.5 and i < - 0.5: phase, note = "Recession", "Growth and inflation weakening together"
    else:                        phase, note = "Transition", "Transitional regime"
    
    return {"phase": phase, "note": note, "growth_z": round(g, 2), "inflation_z": round(i, 2)}

def manage_trajectory_in_s3(current_state: dict) -> list:
    """Stateless design: read trajectory from S3, append/update, then write back (replaces local Trajectory.json)."""
    traj_key = "datalake/macro/trajectory/Macro_Slow_Trajectory.json"
    logger.info("Loading macro trajectory history from S3...")
    
    # Load history; if missing, treat as empty list
    history = download_dict_from_s3(S3_BUCKET_NAME, traj_key)
    if not isinstance(history, list): history = []
    
    new_entry = {
        "date": datetime.now(timezone.utc).strftime("%Y-%m"),
        "phase": current_state["phase"],
        "growth_z": current_state["growth_z"],
        "inflation_z": current_state["inflation_z"]
    }
    
    # Overwrite within the same month; append otherwise
    if history and history[-1].get("date") == new_entry["date"]:
        history[-1] = new_entry
    else:
        history.append(new_entry)
        
    history = history[-24:]  # keep last 24 months
    
    # Persist updated trajectory back to S3
    upload_dict_to_s3(history, S3_BUCKET_NAME, traj_key)
    return history

def run():
    logger.info("=" * 60)
    logger.info("🚀 Macro Engine - Serverless Run Started")
    logger.info("=" * 60)
    
    # 1. Fetch FRED API key from SSM (avoid plaintext secrets)
    fred_api_key = get_ssm_parameter(SSM_FRED_KEY_PATH)
    
    # 2. Fetch fundamentals and compute quadrant
    fundamentals, g_z, i_z = fetch_macro_fundamentals(fred_api_key)
    quadrant = determine_cycle_quadrant(g_z, i_z)
    
    # 3. Fetch high-frequency signals (Skynet)
    logger.info("Fetching high-frequency FRED signals...")
    fast_macro = {}
    for name, code in FRED_FAST_CODES.items():
        s = get_fred_series(code, fred_api_key)
        if s is not None and len(s) > 0:
            fast_macro[name] = float(s.iloc[-1])
            
    # 4. Fetch market prices (yfinance)
    logger.info("Fetching Yahoo Finance macro asset prices...")
    market_prices = {}
    yf_tickers = list(YF_MACRO_CODES.keys())
    yf_data = yf.download(yf_tickers, period="5d", interval="1d", progress=False)["Close"]
    for t in yf_tickers:
        if t in yf_data.columns and not yf_data[t].dropna().empty:
            market_prices[YF_MACRO_CODES[t]] = round(float(yf_data[t].dropna().iloc[-1]), 2)
            
    # 5. Update and load trajectory stored in S3
    trajectory = manage_trajectory_in_s3(quadrant)
    
    # 6. Package final JSON payload
    final_payload = {
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "environment": "AWS-Serverless"
        },
        "current_quadrant": quadrant,
        "fundamentals": fundamentals,
        "fast_macro": fast_macro,
        "market_prices": market_prices,
        "historical_trajectory": trajectory
    }
    
    # 7. Write to S3 data lake
    now = datetime.now()
    s3_key = f"datalake/macro/year={now.year}/month={now.month:02d}/day={now.day:02d}/macro_latest.json"
    success = upload_dict_to_s3(final_payload, S3_BUCKET_NAME, s3_key)
    
    # Also write a stable "latest" snapshot for downstream consumers (e.g., Strategy_Architect)
    upload_dict_to_s3(final_payload, S3_BUCKET_NAME, "datalake/macro/macro_latest.json")
    
    if success:
        logger.info(f"🎉 Macro engine completed! Data written -> s3://{S3_BUCKET_NAME}/{s3_key}")
    else:
        logger.error("❌ Failed to write macro payload to S3.")

if __name__ == "__main__":
    run()