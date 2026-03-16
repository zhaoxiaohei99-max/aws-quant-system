## AWS Quant System (Serverless Scripts)

This repository is a small AWS-first, serverless-friendly quant research pipeline. It pulls market signals, scores candidates, and produces a daily JSON briefing in an S3 “data lake” layout.

### What it does
- **`Market_Events.py`**: macro calendar + earnings calendar + market/news aggregation → writes daily events JSON to S3
- **`Macro_Engine.py`**: FRED macro + market prices + cycle quadrant + trajectory → writes macro JSON to S3
- **`Stock_Technicals.py`**: technical indicators snapshot for a watchlist (and sector cache) → writes technicals JSON to S3
- **`Strategy_Architect.py`**: strategy scoring (Reversal/Trend) over technical snapshots → writes candidate list JSON to S3
- **`Merge_Feed.py`**: merges macro + events + candidates into **one daily briefing** → writes AI feed JSON to S3
- **`run_pipeline.sh`**: runs the above in order, then optionally sends an SNS notification with a pre-signed S3 URL

### S3 layout (high level)
- `datalake/events/year=YYYY/month=MM/day=DD/events.json`
- `datalake/macro/.../macro_latest.json` and `datalake/macro/macro_latest.json`
- `datalake/features/.../technicals.json` and `datalake/features/technicals_latest.json`
- `datalake/screens/.../screen_results.json` and `datalake/screens/screen_results_latest.json`
- `datalake/ai_feed/.../daily_briefing.json` and `datalake/ai_feed/daily_briefing_latest.json`

### Prerequisites
- Python 3.10+ recommended
- AWS credentials available to the runtime (local profile, instance role, or Lambda execution role)
- An S3 bucket you control
- (Optional) AWS SSM Parameter Store entries for API keys

### Required AWS permissions (minimum)
- **SSM**: `ssm:GetParameter` (if you use SSM paths below)
- **S3**: `s3:GetObject`, `s3:PutObject` on your bucket/prefixes
- **SNS** (only for `run_pipeline.sh` notification): `sns:Publish` on your topic

### Configuration via environment variables
All scripts default to safe placeholders for public sharing. Set these environment variables in your runtime:

- **Common**
  - `AWS_REGION` (default: `ap-northeast-1`)
  - `S3_BUCKET_NAME` (default: `your-s3-bucket`)

- **Market events**
  - `S3_TICKERS_KEY` (default: `inputs/tickers.txt`)
  - `SSM_FINNHUB_API_KEY_PATH` (default: `/quant/finnhub-api-key`)

- **Macro engine**
  - `SSM_FRED_KEY_PATH` (default: `/quant/fred-api-key`)

- **Stock technicals**
  - `S3_SECTOR_CACHE_KEY` (default: `features/sector_cache.json`)

- **Strategy architect**
  - `S3_TECHNICALS_KEY` (default: `datalake/features/technicals_latest.json`)
  - `S3_MACRO_KEY` (default: `datalake/macro/macro_latest.json`)

- **Pipeline + notification** (`run_pipeline.sh`)
  - `PROJECT_DIR` (default: `/home/ubuntu/aws-quant-project`)
  - `S3_DAILY_BRIEFING_KEY` (default: `datalake/ai_feed/daily_briefing_latest.json`)
  - `SNS_TOPIC_ARN` (default placeholder in script)

### Install dependencies (local)

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### Run (local)

```bash
export AWS_REGION=ap-northeast-1
export S3_BUCKET_NAME=your-real-bucket

python Market_Events.py
python Macro_Engine.py
python Stock_Technicals.py
python Strategy_Architect.py
python Merge_Feed.py
```

### Notes
- **No secrets in repo**: API keys are expected to be in SSM (recommended) or provided via your own secure mechanism.
- **Data format stability**: JSON keys are kept stable to avoid breaking downstream consumers.

## System Architecture

```mermaid
graph TD
    EB[⏰ EventBridge Scheduler\nMon-Fri, 22:00 UTC] -->|Start Instance| EC2

    subgraph EC2 Instance
        SH[run_pipeline.sh\nFailsafe delay 5min]
        ME[Macro_Engine.py]
        MK[Market_Events.py]
        ST[Stock_Technicals.py]
        SA[Strategy_Architect.py]
        MF[Merge_Feed.py]
        SH --> ME
        SH --> MK
        ME --> ST
        ST --> SA
        SA --> MF
    end

    SSM[🔒 SSM Parameter Store\nAPI Keys - KMS Encrypted] -->|Fetch keys| EC2
    EC2 -->|Read / Write JSON| S3[(📦 S3 Data Lake)]
    MF -->|Daily briefing URL| SNS[📧 SNS Email Notification]
    EC2 -->|Auto shutdown\nFinOps 97% cost reduction| OFF[💤 Instance Stopped]
```

