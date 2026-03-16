#!/bin/bash

# ==========================================
# 🛑 0. Failsafe delay (must be first)
# ==========================================
# Sleep 300 seconds (5 minutes) to allow AWS networking and SSM components to fully initialize.
# This prevents "boot-loop" failures on fresh instance startup.
sleep 300

# 1. Enter your cloud project directory
PROJECT_DIR="${PROJECT_DIR:-/home/ubuntu/aws-quant-project}"
cd "$PROJECT_DIR" || exit

# 2. Activate Python virtual environment
source venv/bin/activate

# 3. Write timestamps to log
echo "========================================" >> crontab_run.log
echo "🚀 Pipeline start time: $(date)" >> crontab_run.log

# 4. Run the 5 scripts in strict order; append output to the log
python Market_Events.py >> crontab_run.log 2>&1
python Macro_Engine.py >> crontab_run.log 2>&1
python Stock_Technicals.py >> crontab_run.log 2>&1
python Strategy_Architect.py >> crontab_run.log 2>&1
python Merge_Feed.py >> crontab_run.log 2>&1

echo "✅ Pipeline completed: $(date)" >> crontab_run.log
echo "========================================" >> crontab_run.log

# ==========================================
# 📧 5. SNS email notification (with pre-signed download link)
# ==========================================
# Step 1: Generate a pre-signed URL for the final JSON (valid for 7 days = 604800 seconds)
S3_BUCKET_NAME="${S3_BUCKET_NAME:-your-s3-bucket}"
S3_DAILY_BRIEFING_KEY="${S3_DAILY_BRIEFING_KEY:-datalake/ai_feed/daily_briefing_latest.json}"
AWS_REGION="${AWS_REGION:-ap-northeast-1}"
SNS_TOPIC_ARN="${SNS_TOPIC_ARN:-arn:aws:sns:ap-northeast-1:YOUR_ACCOUNT_ID:Quant-Daily-Alert}"
REPORT_URL=$(aws s3 presign "s3://${S3_BUCKET_NAME}/${S3_DAILY_BRIEFING_KEY}" --expires-in 604800 --region "$AWS_REGION")

# Step 2: Publish an SNS message including the link
aws sns publish \
    --region "$AWS_REGION" \
    --topic-arn "$SNS_TOPIC_ARN" \
    --subject "🦞 Your daily US equities AI feed is ready" \
    --message "🚀 Good news! The system has completed the full data collection and strategy scoring pipeline.
    
👇 Use the secure link below to view or download the full JSON (no AWS console login required; link valid for 7 days):

$REPORT_URL

Best of luck!"
# ==========================================
# 🔌 6. FinOps shutdown (cost control)
# ==========================================
echo "💤 All tasks completed. Shutting down in 10 seconds to reduce costs..." >> crontab_run.log
sleep 10
sudo shutdown -h now