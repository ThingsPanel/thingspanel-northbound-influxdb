# Run only against disposable local fixture servers; NEVER use real tenant credentials.
# Requires fresh InfluxDB OSS 2.x at 127.0.0.1:28886 and plugin at 127.0.0.1:28887.
import os, json, urllib.request, urllib.error, datetime,time,csv,io
BASE='http://127.0.0.1:28886'; PLUGIN='http://127.0.0.1:28887'; TOKEN='isolated-disposable-influx-acceptance'; NB='local-fixture-token'
def call(url,body=None,token=None,kind='application/json'):
 headers={'Content-Type':kind}
 if token: headers['Authorization']=token
 payload=(json.dumps(body).encode() if kind=='application/json' else body.encode()) if body is not None else None
 with urllib.request.urlopen(urllib.request.Request(url,data=payload,headers=headers),timeout=30) as r:
  return r.status,r.read().decode()
for _ in range(60):
 try:
  if call(BASE+'/health')[0]==200 and call(PLUGIN+'/v1/health',token='Bearer '+NB)[0]==200: break
 except Exception:time.sleep(1)
else: raise RuntimeError('local health wait failed')
s,body=call(BASE+'/api/v2/setup',dict(username='fixtureuser',password='fixture-only-strong-password',org='isolated',bucket='fixture',token=TOKEN,retentionPeriodSeconds=86400))
assert s==201,(s,body)
def request(path,q=None):
 return json.loads(call(PLUGIN+'/v1/'+path,q,'Bearer '+NB)[1])
assert request('describe')['version']=='1.0.2'
q=dict(contractVersion='northbound-connector/v1',connectionId='t1',config=dict(endpoint=BASE,org='isolated',bucket='fixture',measurement='telemetry_1_0_1',fieldTypes=dict(counter='integer')),secrets=dict(token=TOKEN))
assert request('validate',q)['ok']
q['instanceId']=request('open',q)['instanceId']
now=datetime.datetime.now(datetime.timezone.utc).isoformat()
def ev(delivery,event,temp):
 return dict(deliveryId=delivery,eventId=event,deviceId='sensor',eventType='telemetry',occurredAt=now,data=dict(temp=temp,counter=9223372036854775807))
for e in [ev('d1','e1',22),ev('d2','e2',22.4),ev('d3','e1',22)]:
 q['items']=[e]
 a=request('write',q);assert a['results'][0]['status']=='delivered',a
print('Three delivery requests accepted by real InfluxDB: 22, 22.4, replay of 22')
query='from(bucket:"fixture") |> range(start:-1h) |> filter(fn:(r) => r._measurement == "telemetry_1_0_1")'
status,data=call(BASE+'/api/v2/query?org=isolated',query,'Token '+TOKEN,'application/vnd.flux')
assert status==200
print(data)
rows=[]
header=None
for r in csv.reader(io.StringIO(data)):
 if not r or r[0].startswith('#'):continue
 if '_value' in r:header=r;continue
 rows.append(dict(zip(header,r)))
assert sorted((r['event_id'],float(r['_value'])) for r in rows if r['_field']=='temp')==[('e1',22.0),('e2',22.4)]
assert sorted((r['event_id'],int(r['_value'])) for r in rows if r['_field']=='counter')==[('e1',9223372036854775807),('e2',9223372036854775807)]
print('PASS: same-shard integral/fractional values, exact signed max counter, distinct same-time events and replay dedupe.')

# Released stock worker opens before each batch, never closes the per-batch handle.
q.pop('items',None)
q.pop('instanceId',None)
q['connectionId']='stock-worker-lifecycle'
q['config']['measurement']='stock_worker_lifecycle'
first=None
for i in range(300):
 a=request('open',q);assert a['ok'],(i,a)
 if first is None:first=a['instanceId']
 assert a['instanceId']==first,(i,'generation changed without configuration change')
 w=dict(contractVersion=q['contractVersion'],connectionId=q['connectionId'],instanceId=first,items=[ev('batch-'+str(i),'batch-'+str(i),i)])
 a=request('write',w);assert a['results'][0]['status']=='delivered',(i,a)
query='from(bucket:"fixture") |> range(start:-1h) |> filter(fn:(r) => r._measurement == "stock_worker_lifecycle" and r._field == "temp")'
status,data=call(BASE+'/api/v2/query?org=isolated',query,'Token '+TOKEN,'application/vnd.flux')
assert status==200
rows=[];header=None
for r in csv.reader(io.StringIO(data)):
 if not r or r[0].startswith('#'):continue
 if '_value' in r:header=r;continue
 rows.append(dict(zip(header,r)))
assert sorted((r['event_id'],float(r['_value'])) for r in rows)==sorted(('batch-'+str(i),float(i)) for i in range(300))
print('PASS: real InfluxDB readback all 300 open/write cycles without per-batch close; final batch-299 = 299.')
