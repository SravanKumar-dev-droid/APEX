import os, json, time
from datetime import datetime, timezone
import boto3
from dotenv import load_dotenv
load_dotenv()
REGION=os.getenv('AWS_REGION','ap-south-1'); QUEUE=os.environ['SQS_QUEUE_URL']
DDB=boto3.resource('dynamodb',region_name=REGION); SNS=boto3.client('sns',region_name=REGION); SQS=boto3.client('sqs',region_name=REGION)
TABLE=DDB.Table(os.getenv('DYNAMODB_TABLE','NotifyFlowNotifications'))

def update(nid, **fields):
    fields['updated_at']=datetime.now(timezone.utc).isoformat()
    expr=[]; names={}; vals={}
    for i,(k,v) in enumerate(fields.items()): names[f'#k{i}']=k; vals[f':v{i}']=v; expr.append(f'#k{i} = :v{i}')
    TABLE.update_item(Key={'notification_id':nid},UpdateExpression='SET '+', '.join(expr),ExpressionAttributeNames=names,ExpressionAttributeValues=vals)

def deliver(item):
    channel=item['channel']; severity=item['severity']; category=item['event_category']
    # Optional per-severity topic override; otherwise use channel topic.
    category_key=''.join(ch if ch.isalnum() else '_' for ch in category.upper()).strip('_')
    topic=(os.getenv(f'SNS_TOPIC_ARN_{channel}_{severity}_{category_key}') or
           os.getenv(f'SNS_TOPIC_ARN_{channel}_{category_key}') or
           os.getenv(f'SNS_TOPIC_ARN_{channel}_{severity}') or
           os.getenv(f'SNS_TOPIC_ARN_{channel}'))
    subject=f"[{severity}] {item['title']}"
    if channel=='EMAIL':
        if not topic: raise RuntimeError('Set SNS_TOPIC_ARN_EMAIL and subscribe/confirm recipient email on the SNS topic.')
        SNS.publish(TopicArn=topic,Subject=subject[:100],Message=item['message']+f"\n\nCategory: {category}\nNotification ID: {item['notification_id']}")
    elif channel=='SMS':
        if not item.get('phone'): raise RuntimeError('Recipient phone is missing')
        SNS.publish(PhoneNumber=item['phone'],Message=f"{subject}: {item['message']}")
    else: raise RuntimeError(f'Unsupported channel: {channel}')

print('NotifyFlow SQS worker started')
while True:
    response=SQS.receive_message(QueueUrl=QUEUE,MaxNumberOfMessages=10,WaitTimeSeconds=20,AttributeNames=['ApproximateReceiveCount'])
    for msg in response.get('Messages',[]):
        item=json.loads(msg['Body']); nid=item['notification_id']
        try:
            update(nid,status='PENDING',error='')
            deliver(item)
            update(nid,status='SENT',delivered_at=datetime.now(timezone.utc).isoformat(),error='')
            SQS.delete_message(QueueUrl=QUEUE,ReceiptHandle=msg['ReceiptHandle'])
            print('Delivered',nid)
        except Exception as exc:
            count=int(msg.get('Attributes',{}).get('ApproximateReceiveCount','1'))
            update(nid,status='FAILED' if count>=int(os.getenv('MAX_RECEIVE_COUNT','3')) else 'PENDING',retry_count=count,error=str(exc))
            print('Delivery attempt failed',nid,str(exc))
            # Do not delete: SQS visibility timeout + redrive policy handles retries/DLQ.
