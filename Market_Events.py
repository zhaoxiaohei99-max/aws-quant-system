#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🦞 Market_Events.py (Serverless Edition)
Purpose: Aggregate (1) macroeconomic calendar, (2) earnings calendar, and (3) broad/stock-specific news.
Architecture: In-memory only (no local DB). Outputs directly to an AWS S3 data lake.
Merged from: legacy calendar_events.py + legacy market.py
"""

import logging
import requests
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
import os
import yfinance as yf
import boto3

# 导入我们之前写好的 AWS 工具函数
from aws_utils import upload_dict_to_s3, get_ssm_parameter

# ==========================================
# Cloud configuration
# ==========================================
AWS_REGION = os.getenv("AWS_REGION", "ap-northeast-1")
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "your-s3-bucket")
S3_TICKERS_KEY = os.getenv("S3_TICKERS_KEY", "inputs/tickers.txt")

# Optional: where your Finnhub API key is stored in SSM Parameter Store
SSM_FINNHUB_API_KEY_PATH = os.getenv("SSM_FINNHUB_API_KEY_PATH", "/quant/finnhub-api-key")

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

def load_watchlist_from_s3() -> set:
    """Load the watchlist from S3 (replaces local file reads)."""
    try:
        s3_client = boto3.client("s3", region_name=AWS_REGION)
        response = s3_client.get_object(Bucket=S3_BUCKET_NAME, Key=S3_TICKERS_KEY)
        content = response['Body'].read().decode('utf-8')
        tickers = {
            line.split('#')[0].strip().upper()
            for line in content.splitlines()
            if line.strip() and not line.lstrip().startswith('#')
        }
        logger.info(f"✅ Loaded {len(tickers)} watchlist tickers from S3")
        return tickers
    except Exception as e:
        logger.error(f"⚠️ Failed to load watchlist from S3; falling back to default universe: {e}")
        return {"SPY", "QQQ", "AAPL", "MSFT", "NVDA"}  # fallback universe

def fetch_macro_calendar() -> list:
    """Fetch this week's macroeconomic calendar (ForexFactory free XML feed)."""
    events = []
    url = "https://nfs.faireconomy.media/ff_calendar_thisweek.xml"
    now_utc = datetime.now(timezone.utc)
    
    try:
        logger.info("Fetching ForexFactory macro calendar...")
        resp = requests.get(url, timeout=15)
        resp.raise_for_status()
        root = ET.fromstring(resp.content)
        
        for item in root.findall("event"):
            country = item.findtext("country", "")
            impact = item.findtext("impact", "")
            if country != "USD" or impact != "High":
                continue  # only track high-impact USD events
                
            date_str = item.findtext("date", "")
            time_str = item.findtext("time", "")
            title = item.findtext("title", "")
            
            events.append({
                "source": "ForexFactory",
                "entity": "MACRO",
                "content": f"[High-impact macro] {title} (Time: {date_str} {time_str})",
                "url": url,
                "timestamp": now_utc.isoformat()
            })
        logger.info(f"✅ Fetched {len(events)} high-impact USD macro events")
    except Exception as e:
        logger.error(f"❌ Failed to fetch macro calendar: {e}")
        
    return events

def fetch_earnings_calendar(watchlist: set) -> list:
    """Fetch Finnhub earnings calendar."""
    events = []
    if not watchlist:
        return events
        
    try:
        api_key = get_ssm_parameter(SSM_FINNHUB_API_KEY_PATH)
            
        today = datetime.now().strftime('%Y-%m-%d')
        future = (datetime.now() + timedelta(days=14)).strftime('%Y-%m-%d')
        url = f"https://finnhub.io/api/v1/calendar/earnings?from={today}&to={future}&token={api_key}"
        
        logger.info("Fetching Finnhub earnings calendar...")
        resp = requests.get(url, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        
        calendar = data.get("earningsCalendar", [])
        for item in calendar:
            symbol = item.get("symbol", "")
            if symbol in watchlist:
                date = item.get("date", "")
                eps_est = item.get("epsEstimate", "N/A")
                events.append({
                    "source": "Finnhub",
                    "entity": symbol,
                    "content": f"[Earnings] {symbol} reports on {date}; EPS estimate: {eps_est}",
                    "url": url,
                    "timestamp": datetime.now(timezone.utc).isoformat()
                })
        logger.info(f"✅ Matched {len(events)} upcoming earnings events in watchlist")
    except Exception as e:
        logger.error(
            "❌ Failed to fetch earnings calendar (ensure SSM parameter "
            f"{SSM_FINNHUB_API_KEY_PATH} exists and the runtime role has ssm:GetParameter): "
            f"{e}"
        )
        
    return events

def fetch_market_news(watchlist: set) -> list:
    """Fetch broad market and stock-specific news from Yahoo Finance (via yfinance)."""
    events = []
    try:
        logging.getLogger('yfinance').setLevel(logging.ERROR)
        
        # Core macro symbols + first 10 watchlist tickers (avoid rate limits)
        core_symbols = ["^VIX", "CL=F", "DX-Y.NYB", "SPY"] + list(watchlist)[:10]
        logger.info(f"Fetching Yahoo Finance news; scanning {len(core_symbols)} symbols...")
        
        for symbol in core_symbols:
            ticker = yf.Ticker(symbol)
            news_list = ticker.news
            if not news_list:
                continue
                
            for news in news_list[:3]:  # take latest 3 per symbol
                title = news.get("title", "")
                link = news.get("link", "")
                pub_time = news.get("providerPublishTime", 0)
                dt_utc = datetime.fromtimestamp(pub_time, tz=timezone.utc)
                
                events.append({
                    "source": "Yahoo Finance",
                    "entity": symbol,
                    "content": title,
                    "url": link,
                    "timestamp": dt_utc.isoformat()
                })
        logger.info(f"✅ Fetched {len(events)} Yahoo Finance news items")
    except Exception as e:
        logger.error(f"❌ Failed to fetch Yahoo Finance news: {e}")
        
    return events

def run():
    logger.info("=" * 60)
    logger.info("🚀 Market & Calendar Engine - Serverless Run Started")
    logger.info("=" * 60)
    
    # 1. Load watchlist from S3
    watchlist = load_watchlist_from_s3()
    
    # 2. Fetch upstream datasets
    macro_events = fetch_macro_calendar()
    earnings_events = fetch_earnings_calendar(watchlist)
    market_news = fetch_market_news(watchlist)
    
    # 3. Aggregate into a structured payload
    final_payload = {
        "metadata": {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "total_events": len(macro_events) + len(earnings_events) + len(market_news)
        },
        "macro_calendar": macro_events,
        "earnings_calendar": earnings_events,
        "market_news": market_news
    }
    
    # 4. Build S3 partitioned path (e.g., datalake/events/year=2026/month=03/day=15/events.json)
    now = datetime.now()
    s3_key = f"datalake/events/year={now.year}/month={now.month:02d}/day={now.day:02d}/events.json"
    
    # 5. Upload to S3
    success = upload_dict_to_s3(final_payload, S3_BUCKET_NAME, s3_key)
    
    if success:
        logger.info(f"🎉 Done! Data written to S3 data lake -> s3://{S3_BUCKET_NAME}/{s3_key}")
    else:
        logger.error("❌ Failed to write data to S3. Check logs for details.")

if __name__ == "__main__":
    run()