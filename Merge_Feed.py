#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
🦞 Merge_Feed.py (Serverless Edition)
Purpose: Merge the S3 data lake outputs (macro features, market events, and strategy picks) into a clean daily briefing.
Architecture: In-memory read/merge. Automatically prunes redundant history (reduce LLM tokens) and uploads the final AI feed to S3.
"""

import logging
from datetime import datetime, timezone
import json
import os
import boto3

# Shared AWS utilities
from aws_utils import download_dict_from_s3, upload_dict_to_s3

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format='%(asctime)s [%(levelname)s] %(message)s')

# ==========================================
# Cloud configuration
# ==========================================
AWS_REGION = os.getenv("AWS_REGION", "ap-northeast-1")
S3_BUCKET_NAME = os.getenv("S3_BUCKET_NAME", "your-s3-bucket")

def prune_macro_trajectory(macro_data: dict) -> dict:
    """
    Cost control: prune macro trajectory to only keep the latest record.
    This prevents wasting tokens when sending payloads to an LLM.
    """
    if not macro_data:
        return {}
    
    # Modify in-place
    if "historical_trajectory" in macro_data:
        traj = macro_data["historical_trajectory"]
        if isinstance(traj, list) and len(traj) > 0:
            macro_data["historical_trajectory"] = [traj[-1]]
            logger.info("✂️ Pruned macro trajectory to the latest month to reduce tokens.")
            
    return macro_data

def run():
    logger.info("=" * 60)
    logger.info("📦 Merge_Feed Engine - Serverless Run Started")
    logger.info("=" * 60)
    
    now = datetime.now()
    
    # 1. Define S3 inputs
    s3_macro_key = "datalake/macro/macro_latest.json"
    s3_screens_key = "datalake/screens/screen_results_latest.json"
    # Events are date-partitioned; build today's key dynamically
    s3_events_key = f"datalake/events/year={now.year}/month={now.month:02d}/day={now.day:02d}/events.json"
    
    # 2. Fetch inputs
    logger.info("Fetching the latest signals from the S3 data lake...")
    macro_data = download_dict_from_s3(S3_BUCKET_NAME, s3_macro_key)
    screens_data = download_dict_from_s3(S3_BUCKET_NAME, s3_screens_key)
    events_data = download_dict_from_s3(S3_BUCKET_NAME, s3_events_key)
    
    # 3. Prune and clean
    macro_data = prune_macro_trajectory(macro_data or {})
    
    # 4. Assemble final AI feed payload
    final_briefing = {
        "report_metadata": {
            "date": now.strftime("%Y-%m-%d"),
            "system_version": "AWS Cloud-Native V1.0",
            "components_merged": {
                "macro_included": bool(macro_data),
                "screens_included": bool(screens_data),
                "events_included": bool(events_data)
            }
        },
        "PART_1_MACRO_ENVIRONMENT": macro_data,
        "PART_2_MARKET_EVENTS": events_data,
        "PART_3_QUANT_SCREENS": screens_data
    }
    
    # 5. Upload to S3 (AI feed)
    s3_output_archive = f"datalake/ai_feed/year={now.year}/month={now.month:02d}/day={now.day:02d}/daily_briefing.json"
    s3_output_latest = "datalake/ai_feed/daily_briefing_latest.json"
    
    upload_dict_to_s3(final_briefing, S3_BUCKET_NAME, s3_output_archive)
    success = upload_dict_to_s3(final_briefing, S3_BUCKET_NAME, s3_output_latest)
    
    if success:
        logger.info("🎉 Daily briefing merged successfully!")
        logger.info(f"👉 AI briefing is ready: s3://{S3_BUCKET_NAME}/{s3_output_latest}")
    else:
        logger.error("❌ Failed to upload daily briefing to S3.")

if __name__ == "__main__":
    run()