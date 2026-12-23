import os, json, sqlite3, uuid, hashlib
from datetime import datetime, timezone, timedelta
from flask import Flask, request, jsonify, send_from_directory
from dotenv import load_dotenv

load_dotenv()
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DB_PATH = os.path.join(os.path.dirname(__file__), 'notifyflow.db')
MODE = os.getenv('APP_MODE', 'local').lower()
app = Flask(__name__, static_folder=os.path.join(ROOT, 'frontend'))


def now_iso(): return datetime.now(timezone.utc).isoformat()
def db():
    c = sqlite3.connect(DB_PATH); c.row_factory = sqlite3.Row
    c.execute('''CREATE TABLE IF NOT EXISTS notifications (
      notification_id TEXT PRIMARY KEY, recipient_id TEXT NOT NULL, email TEXT, phone TEXT,
      event_category TEXT NOT NULL, severity TEXT NOT NULL, channel TEXT NOT NULL,
      title TEXT NOT NULL, message TEXT NOT NULL, dedupe_key TEXT, window_seconds INTEGER,
      status TEXT NOT NULL, retry_count INTEGER DEFAULT 0, error TEXT, created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL, delivered_at TEXT)''')
    c.execute('''CREATE TABLE IF NOT EXISTS dedupe_keys (dedupe_key TEXT PRIMARY KEY, expires_at TEXT NOT NULL)''')
    return c


def aws_clients():
    import boto3
    region = os.getenv('AWS_REGION', 'ap-south-1')
    return boto3.client('sqs', region_name=region), boto3.resource('dynamodb', region_name=region)


def public(row):
    d = dict(row)
    if d.get('email'): d['email'] = d['email'][:2] + '***' + d['email'][d['email'].find('@'):]
    if d.get('phone'): d['phone'] = '***' + d['phone'][-4:]
    return d


def persist_aws(item):
    _, dynamodb = aws_clients()
    table = dynamodb.Table(os.getenv('DYNAMODB_TABLE', 'NotifyFlowNotifications'))
    table.put_item(Item={k: (v if v is not None else '') for k, v in item.items()})


def enqueue(item):
    sqs, _ = aws_clients()
    sqs.send_message(QueueUrl=os.environ['SQS_QUEUE_URL'], MessageBody=json.dumps(item))


@app.get('/')
def home(): return send_from_directory(app.static_folder, 'index.html')
@app.get('/<path:path>')
def static_files(path): return send_from_directory(app.static_folder, path)

@app.get('/api/health')
def health(): return jsonify({'ok': True, 'mode': MODE})

@app.get('/api/notifications')
def list_notifications():
    if MODE == 'aws':
        try:
            _, dynamodb = aws_clients(); table = dynamodb.Table(os.getenv('DYNAMODB_TABLE', 'NotifyFlowNotifications'))
            rows = table.scan().get('Items', [])
            rows.sort(key=lambda x: x.get('created_at',''), reverse=True)
            return jsonify([public(x) for x in rows[:300]])
        except Exception as e: return jsonify({'error': str(e)}), 500
    c = db(); rows = c.execute('SELECT * FROM notifications ORDER BY created_at DESC LIMIT 300').fetchall(); c.close()
    return jsonify([public(r) for r in rows])

@app.get('/api/stats')
def stats():
    rows_resp = list_notifications()
    rows = rows_resp.get_json() if rows_resp.status_code == 200 else []
    if isinstance(rows, dict): return jsonify(rows), 500
    out = {'total':len(rows), 'sent':0, 'pending':0, 'failed':0, 'suppressed':0, 'priority':{'CRITICAL':0,'HIGH':0,'MEDIUM':0,'LOW':0}}
    for x in rows:
        s=x.get('status','').upper(); out[{'SENT':'sent','PENDING':'pending','FAILED':'failed','SUPPRESSED':'suppressed'}.get(s,'pending')] += 1
        sev=x.get('severity','MEDIUM').upper()
        if sev in out['priority']: out['priority'][sev] += 1
    return jsonify(out)

@app.post('/api/notifications')
def create_notification():
    data=request.get_json(silent=True) or {}
    required=['recipient_id','event_category','severity','channel','title','message']
    missing=[k for k in required if not str(data.get(k,'')).strip()]
    if missing: return jsonify({'error':'Missing required fields: '+', '.join(missing)}),400
    severity=str(data['severity']).upper(); channel=str(data['channel']).upper()
    if severity not in ['CRITICAL','HIGH','MEDIUM','LOW']: return jsonify({'error':'Invalid severity'}),400
    if channel not in ['EMAIL','SMS']: return jsonify({'error':'Channel must be EMAIL or SMS'}),400
    if channel=='EMAIL' and not data.get('email'): return jsonify({'error':'Email is required for EMAIL channel'}),400
    if channel=='SMS' and not data.get('phone'): return jsonify({'error':'Phone is required for SMS channel'}),400
    window=max(0,min(int(data.get('window_seconds',300)),86400)); key=str(data.get('dedupe_key') or '').strip()
    nid=str(uuid.uuid4()); created=now_iso(); status='PENDING'; item={
      'notification_id':nid,'recipient_id':str(data['recipient_id']),'email':str(data.get('email') or ''),'phone':str(data.get('phone') or ''),
      'event_category':str(data['event_category']),'severity':severity,'channel':channel,'title':str(data['title']),'message':str(data['message']),
      'dedupe_key':key,'window_seconds':window,'status':status,'retry_count':0,'error':'','created_at':created,'updated_at':created,'delivered_at':''}
    if MODE=='aws':
        try:
            if key:
                _, dynamodb=aws_clients(); dtable=dynamodb.Table(os.getenv('DYNAMODB_DEDUPE_TABLE','NotifyFlowDedupe'))
                expires=int((datetime.now(timezone.utc)+timedelta(seconds=window)).timestamp())
                try: dtable.put_item(Item={'dedupe_key':key,'expires_at':expires},ConditionExpression='attribute_not_exists(dedupe_key) OR expires_at < :now',ExpressionAttributeValues={':now':int(datetime.now(timezone.utc).timestamp())})
                except Exception as e:
                    if 'ConditionalCheckFailed' in str(e): item['status']='SUPPRESSED'; item['error']='Duplicate suppressed within configured window'; persist_aws(item); return jsonify(item),201
                    raise
            persist_aws(item); enqueue(item)
        except Exception as e: return jsonify({'error':f'AWS enqueue failed: {e}'}),500
    else:
        c=db();
        if key:
            existing=c.execute('SELECT expires_at FROM dedupe_keys WHERE dedupe_key=?',(key,)).fetchone()
            if existing and existing['expires_at']>created: status='SUPPRESSED'; item['status']=status; item['error']='Duplicate suppressed within configured window'
            else: c.execute('INSERT OR REPLACE INTO dedupe_keys VALUES (?,?)',(key,(datetime.now(timezone.utc)+timedelta(seconds=window)).isoformat()))
        c.execute('''INSERT INTO notifications VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',tuple(item[k] for k in ['notification_id','recipient_id','email','phone','event_category','severity','channel','title','message','dedupe_key','window_seconds','status','retry_count','error','created_at','updated_at','delivered_at']))
        c.commit(); c.close()
    return jsonify(item),201

@app.post('/api/simulate')
def simulate():
    if MODE=='aws': return jsonify({'error':'Local simulation is disabled in AWS mode. Start the SQS worker.'}),400
    c=db(); rows=c.execute("SELECT notification_id FROM notifications WHERE status='PENDING'").fetchall()
    for r in rows: c.execute("UPDATE notifications SET status='SENT', updated_at=?, delivered_at=?, error='' WHERE notification_id=?",(now_iso(),now_iso(),r['notification_id']))
    c.commit(); c.close(); return jsonify({'processed':len(rows),'message':'Local queue simulation completed. No real email/SMS was sent.'})

@app.post('/api/notifications/<nid>/retry')
def retry(nid):
    if MODE=='aws':
        try:
            _, dynamodb=aws_clients(); table=dynamodb.Table(os.getenv('DYNAMODB_TABLE','NotifyFlowNotifications'))
            item=table.get_item(Key={'notification_id':nid}).get('Item')
            if not item: return jsonify({'error':'Notification not found'}),404
            if item.get('status') not in ['FAILED','PENDING']: return jsonify({'error':'Only failed or pending notifications can be retried'}),400
            item['status']='PENDING'; item['retry_count']=int(item.get('retry_count',0))+1; item['updated_at']=now_iso(); item['error']='Manual retry requested'
            persist_aws(item); enqueue(item); return jsonify({'message':'Notification queued for retry','notification_id':nid})
        except Exception as e: return jsonify({'error':str(e)}),500
    c=db(); row=c.execute('SELECT * FROM notifications WHERE notification_id=?',(nid,)).fetchone()
    if not row: c.close(); return jsonify({'error':'Notification not found'}),404
    if row['status'] not in ['FAILED','PENDING']: c.close(); return jsonify({'error':'Only failed or pending notifications can be retried'}),400
    c.execute("UPDATE notifications SET status='PENDING', retry_count=retry_count+1, updated_at=?, error='Manual retry requested' WHERE notification_id=?",(now_iso(),nid)); c.commit(); c.close()
    return jsonify({'message':'Notification returned to pending queue. Run local simulation to process it.','notification_id':nid})

if __name__=='__main__': app.run(host='0.0.0.0',port=int(os.getenv('PORT',5000)),debug=False)
