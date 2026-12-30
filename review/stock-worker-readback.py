# Only disposable local test servers.
import csv, io, json, urllib.request, time
BASE='http://127.0.0.1:28886'
TOKEN='isolated-disposable-influx-acceptance'
def call(url, body=None, token=None, content='application/json'):
    headers={'Content-Type':content}
    if token: headers['Authorization']='Token '+token
    with urllib.request.urlopen(urllib.request.Request(url,data=body,headers=headers),timeout=30) as r:
        return r.status,r.read().decode()
import sys
if sys.argv[1]=='setup':
    for _ in range(60):
        try:
            if call(BASE+'/health')[0]==200:break
        except Exception: time.sleep(1)
    else: raise RuntimeError('InfluxDB health timeout')
    status,_=call(BASE+'/api/v2/setup',json.dumps(dict(username='fixtureuser',password='fixture-only-strong-password',org='isolated',bucket='fixture',token=TOKEN,retentionPeriodSeconds=86400)).encode())
    assert status==201
elif sys.argv[1]=='readback':
    status,data=call(BASE+'/api/v2/query?org=isolated',b'from(bucket:"fixture") |> range(start:-1h) |> filter(fn:(r) => r._measurement == "official_worker_lifecycle")',TOKEN,'application/vnd.flux')
    assert status==200
    rows=[];header=None
    for r in csv.reader(io.StringIO(data)):
        if not r or r[0].startswith('#'):continue
        if '_value' in r:header=r;continue
        rows.append(dict(zip(header,r)))
    assert sorted((r['event_id'],float(r['_value'])) for r in rows if r['_field']=='temp')==[('official-batch-%03d'%i,float(i)) for i in range(300)]
    assert sorted((r['event_id'],float(r['_value'])) for r in rows if r['_field']=='seq')==[('official-large-%03d'%i,float(i)) for i in range(20)]
    assert sorted(r['event_id'] for r in rows if r['_field']=='str63' and r['_value']=='a'*1024)==['official-large-%03d'%i for i in range(20)]
    assert all(r['event_id'] != 'official-foreign' for r in rows)
    print('PASS real destination readback exactly all 300 worker events and 20 large retried events; foreign event absent.')
else:raise ValueError('unknown mode')
