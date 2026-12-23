# NotifyFlow — Priority-Aware Multi-Channel Notification & Deduplication Service

A Flask dashboard and worker for priority-aware email/SMS notification dispatch, duplicate suppression, delivery history, retry handling and AWS integration.

## Included features
- Create notifications with recipient ID, event category, severity, channel, title and message.
- Priority distribution and notification history with timestamps, statuses and retry counts.
- Local duplicate suppression using a configurable time window.
- Local queue simulation for UI/demo testing (does **not** send real messages).
- AWS mode: SQS queue, SNS email/SMS delivery and DynamoDB lifecycle records.
- Manual retry endpoint/button; SQS visibility timeout and redrive/DLQ policy provide automatic retry attempts.
- Mask recipient email/phone in the history view.
- IAM policy template with scoped resource ARNs.

## 1. Run locally (no AWS account required)
Open PowerShell in `notifyflow-enhanced/backend`:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
Copy-Item .env.example .env
python app.py
```
Open `http://127.0.0.1:5000`. Create test notifications and click **Run local queue simulation**. This marks pending items as sent for demonstration only; no email/SMS is actually delivered.

## 2. AWS architecture and setup
Use an AWS account and a least-privilege IAM role. Create:
1. Standard SQS queue `NotifyFlowQueue` and a dead-letter queue. Configure the source queue redrive policy with `maxReceiveCount` 3 (or the value used by `MAX_RECEIVE_COUNT`) and a visibility timeout longer than the worker's expected SNS call.
2. DynamoDB table `NotifyFlowNotifications` with partition key `notification_id` (String).
3. DynamoDB table `NotifyFlowDedupe` with partition key `dedupe_key` (String). Enable TTL on numeric attribute `expires_at`.
4. SNS Standard topic `NotifyFlowEmail`. Subscribe your email address and click the confirmation link sent by AWS. SNS email delivery goes to confirmed subscribers of this topic. This topic-based starter sends each email notification to all confirmed subscribers; it is not private per-recipient routing. For recipient-specific delivery, implement a verified endpoint/topic mapping before production.
5. Optionally create SNS SMS configuration and ensure SMS publishing is permitted for your account/region. SMS publishing can incur charges and may have country-specific registration requirements.
6. Give the backend/worker IAM role only the required SQS, SNS and DynamoDB actions. Adapt the template in `infrastructure/iam-policies` and replace placeholders with actual ARNs.

Copy `.env.example` to `backend/.env`, then set:

```env
APP_MODE=aws
AWS_REGION=ap-south-1
SQS_QUEUE_URL=https://sqs.ap-south-1.amazonaws.com/ACCOUNT_ID/NotifyFlowQueue
DYNAMODB_TABLE=NotifyFlowNotifications
DYNAMODB_DEDUPE_TABLE=NotifyFlowDedupe
SNS_TOPIC_ARN_EMAIL=arn:aws:sns:ap-south-1:ACCOUNT_ID:NotifyFlowEmail
MAX_RECEIVE_COUNT=3
```

Configure AWS credentials using an IAM role (recommended on EC2) or the AWS CLI credential provider chain. Do not paste access keys into source code or commit `.env`.

Start the API in one PowerShell terminal from `backend`:

```powershell
python app.py
```

Start the worker in a second terminal from the project root (activate the same venv and load the same backend `.env`):

```powershell
cd workers
python notification_worker.py
```

The worker consumes SQS messages, publishes through SNS, and updates DynamoDB. If delivery fails, it leaves the message in SQS so the queue's redrive policy can retry it and eventually move it to the DLQ. The manual Retry button re-enqueues a failed/pending record.

## Routing and production notes
- The worker currently routes by channel (EMAIL/SMS), adds severity/category to the email content and uses optional severity-specific SNS topic variables such as `SNS_TOPIC_ARN_EMAIL_CRITICAL` before falling back to `SNS_TOPIC_ARN_EMAIL`.
- A single SNS email topic broadcasts to all confirmed subscribers. Do not use that configuration for confidential, recipient-specific notifications. Add an authenticated recipient-to-endpoint mapping and access controls before production.
- SQS/DynamoDB/SNS require AWS resources and permissions; local mode is not real delivery. This is a learning/demo starter, not a production-hardened service. Add authentication, input/rate limiting, encryption and retention policies, observability/alarms, endpoint verification, and robust idempotency before production.
- DynamoDB deduplication table uses conditional writes and TTL. TTL deletion is asynchronous; the conditional `expires_at` check ensures expired keys can be replaced even before TTL cleanup.
