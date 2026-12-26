"""Black-box API and dispatch race checks; run with `python -m unittest -v`."""
import hashlib, hmac, json, os, pathlib, socket, sqlite3, subprocess, sys, tempfile, threading, time, unittest, urllib.error, urllib.request, uuid

ROOT=pathlib.Path(__file__).resolve().parent
def call(base,method,path,data=None,token=None,extra=None):
    raw=json.dumps(data,separators=(',',':')).encode() if data is not None else None
    headers={'Content-Type':'application/json',**(extra or {})}
    if token: headers['Authorization']='Bearer '+token
    req=urllib.request.Request(base+path,data=raw,headers=headers,method=method)
    try:
        with urllib.request.urlopen(req,timeout=4) as r: return r.status,json.loads(r.read())
    except urllib.error.HTTPError as e: return e.code,json.loads(e.read())

class ApiFlow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(); cls.db=str(pathlib.Path(cls.tmp.name)/'api.sqlite3')
        cls.log_path=str(pathlib.Path(cls.tmp.name)/'server.log'); cls.log_file=open(cls.log_path,'w+')
        with socket.socket() as s: s.bind(('127.0.0.1',0)); cls.port=s.getsockname()[1]
        cls.base=f'http://127.0.0.1:{cls.port}'; env=os.environ.copy(); env.update({'PORT':str(cls.port),'HOST':'127.0.0.1','TOMATO_DB':cls.db,'RATE_LIMIT_PER_MINUTE':'10000','ENABLE_EVAL_ACTORS':'true'})
        cls.proc=subprocess.Popen([sys.executable,str(ROOT/'server.py')],cwd=ROOT,env=env,stdout=cls.log_file,stderr=subprocess.STDOUT)
        for _ in range(100):
            try:
                with urllib.request.urlopen(cls.base+'/docs',timeout=.2): break
            except Exception: time.sleep(.05)
        else: raise RuntimeError('API did not start')

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate(); cls.proc.wait(timeout=5); cls.log_file.close(); cls.tmp.cleanup()

    def test_payment_state_dispatch_race_and_idempotency(self):
        _,actors=call(self.base,'POST','/api/eval/actors',{'riders':2,'restaurants':1,'customers':2,'near':{'lat':40.7,'lng':-74.0},'rider_capacity':1})
        rider1,rider2=actors['riders']; restaurant=actors['restaurants'][0]; customer=actors['customers'][0]
        data={'restaurant_id':restaurant['id'],'lat':40.71,'lng':-74.01,'total':19.5}
        status,order=call(self.base,'POST','/api/orders',data,customer['token'],{'Idempotency-Key':'same-key'})
        self.assertEqual(status,201); self.assertEqual(order['status'],'PENDING_PAYMENT')
        _,again=call(self.base,'POST','/api/orders',data,customer['token'],{'Idempotency-Key':'same-key'}); self.assertEqual(order['id'],again['id'])
        body={'id':'evt-'+uuid.uuid4().hex,'type':'payment.succeeded','data':{'order_id':order['id'],'amount':19.5}}
        raw=json.dumps(body,separators=(',',':')).encode(); stamp=int(time.time()); sig=hmac.new(b'whsec_aiopen_r2_test',str(stamp).encode()+b'.'+raw,hashlib.sha256).hexdigest()
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra={'X-Signature':f't={stamp},v1=bad'})[0],401)
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra={'X-Signature':f't={stamp},v1={sig}'})[0],200)
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra={'X-Signature':f't={stamp},v1={sig}'})[1].get('duplicate'),True)
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])[0],409)
        call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'ACCEPTED'},restaurant['token'])
        c=sqlite3.connect(self.db); c.execute("UPDATE actors SET updated=? WHERE role='rider'",(time.time()-120,)); c.commit(); c.close()
        call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])
        call(self.base,'POST',f"/api/riders/{rider1['id']}/location",{'lat':40.7,'lng':-74.0},rider1['token'])
        call(self.base,'POST',f"/api/riders/{rider2['id']}/location",{'lat':40.701,'lng':-74.001},rider2['token'])
        time.sleep(.3)
        # Add a competing valid offer to exercise atomic parallel acceptance.
        c=sqlite3.connect(self.db); live=c.execute("SELECT COUNT(*) FROM offers WHERE order_id=? AND state='OPEN' AND expires>?",(order['id'],time.time())).fetchone()[0]; self.assertEqual(live,1)
        first=c.execute("SELECT rider_id FROM offers WHERE order_id=? AND state='OPEN' LIMIT 1",(order['id'],)).fetchone()[0]; c.commit()
        first_rider=rider1 if first==rider1['id'] else rider2; other_rider=rider2 if first==rider1['id'] else rider1
        c.execute("INSERT INTO offers(id,order_id,rider_id,expires,state) VALUES(?,?,?,?, 'OPEN')",('competing-'+uuid.uuid4().hex,order['id'],other_rider['id'],time.time()+30)); c.commit(); c.close()
        _,offers1=call(self.base,'GET',f"/api/riders/{rider1['id']}/offers",token=rider1['token'])
        _,offers2=call(self.base,'GET',f"/api/riders/{rider2['id']}/offers",token=rider2['token'])
        first_offers=offers1['offers'] if first_rider==rider1 else offers2['offers']; other_offers=offers2['offers'] if other_rider==rider2 else offers1['offers']
        candidates=[(first_rider,next(x for x in first_offers if x['order_id']==order['id'])),(other_rider,next(x for x in other_offers if x['order_id']==order['id']))]
        results=[]; lock=threading.Lock()
        def accept(item):
            rider,offer=item; result=call(self.base,'POST',f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",{},rider['token'])[0]
            with lock: results.append(result)
        ts=[threading.Thread(target=accept,args=(x,)) for x in candidates]
        [x.start() for x in ts]; [x.join() for x in ts]
        self.assertEqual(results.count(200),1); self.assertEqual(sum(x>=400 for x in results),1)
        _,current=call(self.base,'GET',f"/api/orders/{order['id']}",token=customer['token']); self.assertIn(current['rider_id'],(rider1['id'],rider2['id']))
        winner=rider1 if current['rider_id']==rider1['id'] else rider2
        call(self.base,'POST',f"/api/riders/{winner['id']}/location",{'lat':40.705,'lng':-74.005},winner['token'])
        _,support=call(self.base,'POST','/api/support/ask',{'order_id':order['id'],'question':'where is my order?'},customer['token'])
        self.assertEqual(support['status'],'READY'); self.assertIn('lookup_order',support['tool_calls']); self.assertIn('estimated arrival',support['answer'])

    def test_z_200_order_100_rider_simulation(self):
        try: result=subprocess.run([sys.executable,str(ROOT/'simulator.py'),'--base',self.base],cwd=ROOT,capture_output=True,text=True,timeout=60)
        except subprocess.TimeoutExpired as e:
            c=sqlite3.connect(self.db); diagnostic={'statuses':c.execute('SELECT status,COUNT(*) FROM orders GROUP BY status').fetchall(),'offers':c.execute('SELECT state,COUNT(*) FROM offers GROUP BY state').fetchall(),'riders':c.execute("SELECT COUNT(*),MIN(updated),MAX(updated) FROM actors WHERE role='rider'").fetchall()}; c.close()
            self.fail('simulator timeout; output: '+str(e.stdout)+' '+str(e.stderr)+'; db: '+str(diagnostic)+'\n'+pathlib.Path(self.log_path).read_text(errors='replace')[-5000:])
        self.assertEqual(result.returncode,0,msg=result.stdout+'\n'+result.stderr+'\n'+pathlib.Path(self.log_path).read_text(errors='replace'))
        self.assertIn('Orders created: 200',result.stdout)


class DispatchBenchmark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(); cls.db=str(pathlib.Path(cls.tmp.name)/'dispatch.sqlite3')
        cls.log_path=str(pathlib.Path(cls.tmp.name)/'server.log'); cls.log_file=open(cls.log_path,'w+')
        with socket.socket() as s: s.bind(('127.0.0.1',0)); cls.port=s.getsockname()[1]
        cls.base=f'http://127.0.0.1:{cls.port}'; env=os.environ.copy(); env.update({'PORT':str(cls.port),'HOST':'127.0.0.1','TOMATO_DB':cls.db,'RATE_LIMIT_PER_MINUTE':'10000','ENABLE_EVAL_ACTORS':'true'})
        cls.proc=subprocess.Popen([sys.executable,str(ROOT/'server.py')],cwd=ROOT,env=env,stdout=cls.log_file,stderr=subprocess.STDOUT)
        for _ in range(100):
            try:
                with urllib.request.urlopen(cls.base+'/docs',timeout=.2): break
            except Exception: time.sleep(.05)
        else: raise RuntimeError('API did not start')

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate(); cls.proc.wait(timeout=5); cls.log_file.close(); cls.tmp.cleanup()

    def test_300_order_dispatch_benchmark(self):
        result=subprocess.run([sys.executable,str(ROOT/'simulator.py'),'--base',self.base,'--dispatch','--orders','300','--riders','100'],cwd=ROOT,capture_output=True,text=True,timeout=150)
        self.assertEqual(result.returncode,0,msg=result.stdout+'\n'+result.stderr+'\n'+pathlib.Path(self.log_path).read_text(errors='replace')[-5000:])
        self.assertIn('Offers assigned: 300/300',result.stdout)

    def test_300_order_accepted_assignment_benchmark(self):
        result=subprocess.run([sys.executable,str(ROOT/'simulator.py'),'--base',self.base,'--accept','--orders','300','--riders','100'],cwd=ROOT,capture_output=True,text=True,timeout=240)
        self.assertEqual(result.returncode,0,msg=result.stdout+'\n'+result.stderr+'\n'+pathlib.Path(self.log_path).read_text(errors='replace')[-5000:])
        self.assertIn('persisted rider assignments: 300/300',result.stdout)
        self.assertIn('max rider load: 3/3',result.stdout)

if __name__=='__main__': unittest.main()
