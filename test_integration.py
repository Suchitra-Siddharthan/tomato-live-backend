"""Black-box API and dispatch race checks; run with `python -m unittest -v`."""
import hashlib, hmac, json, os, pathlib, socket, sqlite3, subprocess, sys, tempfile, threading, time, unittest, urllib.error, urllib.request, uuid
import server

ROOT=pathlib.Path(__file__).resolve().parent
TEST_JWT_SECRET='local-integration-test-jwt-secret-0001'
TEST_WEBHOOK_SECRET='whsec_aiopen_r2_test'
server.JWT_SECRET=TEST_JWT_SECRET.encode()

def local_env(port,db,rate_limit='10000'):
    env=os.environ.copy()
    env.update({'PORT':str(port),'HOST':'127.0.0.1','TOMATO_DB':db,'RATE_LIMIT_PER_MINUTE':rate_limit,'ENABLE_EVAL_ACTORS':'true','JWT_SECRET':TEST_JWT_SECRET,'WEBHOOK_SECRET':TEST_WEBHOOK_SECRET})
    return env

def call(base,method,path,data=None,token=None,extra=None):
    raw=json.dumps(data,separators=(',',':')).encode() if data is not None else None
    headers={'Content-Type':'application/json',**(extra or {})}
    if token: headers['Authorization']='Bearer '+token
    req=urllib.request.Request(base+path,data=raw,headers=headers,method=method)
    try:
        with urllib.request.urlopen(req,timeout=4) as r: return r.status,json.loads(r.read())
    except urllib.error.HTTPError as e: return e.code,json.loads(e.read())

def payment_signature(body,stamp=None):
    raw=json.dumps(body,separators=(',',':')).encode()
    stamp=int(time.time()) if stamp is None else stamp
    signature=hmac.new(TEST_WEBHOOK_SECRET.encode(),str(stamp).encode()+b'.'+raw,hashlib.sha256).hexdigest()
    return {'X-Signature':f't={stamp},v1={signature}'}

def read_sse_event(base,order_id,token,last_event_id,event_type,after_headers=None):
    req=urllib.request.Request(base+f'/api/orders/{order_id}/track',headers={'Authorization':'Bearer '+token,'Last-Event-ID':str(last_event_id)})
    with urllib.request.urlopen(req,timeout=8) as response:
        if response.headers.get('Content-Type','').split(';')[0]!='text/event-stream':
            raise AssertionError(f'unexpected tracking content type: {response.headers.get("Content-Type")}')
        if after_headers:
            after_headers()
        while True:
            line=response.readline()
            if not line:
                break
            if line.startswith(b'data: '):
                payload=json.loads(line[6:])
                if payload.get('type')==event_type:
                    return payload
    raise AssertionError(f'SSE event {event_type!r} was not received')

class ApiFlow(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(); cls.db=str(pathlib.Path(cls.tmp.name)/'api.sqlite3')
        cls.log_path=str(pathlib.Path(cls.tmp.name)/'server.log'); cls.log_file=open(cls.log_path,'w+')
        with socket.socket() as s: s.bind(('127.0.0.1',0)); cls.port=s.getsockname()[1]
        cls.base=f'http://127.0.0.1:{cls.port}'; cls.env=local_env(cls.port,cls.db)
        cls.proc=subprocess.Popen([sys.executable,str(ROOT/'server.py')],cwd=ROOT,env=cls.env,stdout=cls.log_file,stderr=subprocess.STDOUT)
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
        self.assertEqual(status,201); self.assertEqual(order['status'],'PENDING_PAYMENT'); self.assertEqual(order['total'],19.5)
        _,again=call(self.base,'POST','/api/orders',data,customer['token'],{'Idempotency-Key':'same-key'}); self.assertEqual(order['id'],again['id'])
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'ACCEPTED'},restaurant['token'])[0],409)
        body={'id':'evt-'+uuid.uuid4().hex,'type':'payment.succeeded','data':{'order_id':order['id'],'amount':19.5}}
        signature=payment_signature(body)
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra={'X-Signature':'t=1,v1=bad'})[0],401)
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra=payment_signature(body,int(time.time())-301))[0],401)
        invalid_amount={'id':body['id'],'type':body['type'],'data':{'order_id':order['id'],'amount':99}}
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',invalid_amount,extra=payment_signature(invalid_amount))[0],400)
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra=signature)[0],200)
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra=signature)[1].get('duplicate'),True)
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])[0],409)
        call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'ACCEPTED'},restaurant['token'])
        c=sqlite3.connect(self.db); c.execute("UPDATE actors SET updated=? WHERE role='rider'",(time.time()-120,)); c.commit(); c.close()
        call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])
        call(self.base,'POST',f"/api/riders/{rider1['id']}/location",{'lat':40.7,'lng':-74.0},rider1['token'])
        call(self.base,'POST',f"/api/riders/{rider2['id']}/location",{'lat':40.701,'lng':-74.001},rider2['token'])
        deadline=time.time()+5
        while time.time()<deadline:
            c=sqlite3.connect(self.db); live=c.execute("SELECT COUNT(*) FROM offers WHERE order_id=? AND state='OPEN' AND expires>?",(order['id'],time.time())).fetchone()[0]; c.close()
            if live: break
            time.sleep(.05)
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
        snapshot=read_sse_event(self.base,order['id'],customer['token'],0,'order_snapshot')
        self.assertEqual(snapshot['status'],'READY'); self.assertIsNotNone(snapshot['eta_seconds'])
        c=sqlite3.connect(self.db); last_event_id=c.execute('SELECT COALESCE(MAX(seq),0) FROM order_events WHERE order_id=?',(order['id'],)).fetchone()[0]; c.close()
        def ping_rider():
            self.assertEqual(call(self.base,'POST',f"/api/riders/{winner['id']}/location",{'lat':40.705,'lng':-74.005},winner['token'])[0],200)
        location_event=read_sse_event(self.base,order['id'],customer['token'],last_event_id,'location',ping_rider)
        self.assertEqual(location_event['rider_id'],winner['id']); self.assertEqual(location_event['lat'],40.705); self.assertGreaterEqual(location_event['eta_seconds'],60)
        _,support=call(self.base,'POST','/api/support/ask',{'order_id':order['id'],'question':'where is my order?'},customer['token'])
        self.assertEqual(support['status'],'READY'); self.assertIn('lookup_order',support['tool_calls']); self.assertIn('estimated arrival',support['answer'])
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'PICKED_UP'},winner['token'])[0],200)
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'CANCELLED'},winner['token'])[0],409)
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'DELIVERED'},winner['token'])[0],200)
        pending_status,pending=call(self.base,'POST','/api/orders',data,customer['token'],{'Idempotency-Key':'cancel-before-pickup'})
        self.assertEqual(pending_status,201)
        _,late=call(self.base,'POST','/api/support/ask',{'order_id':pending['id'],'question':'why is my order late?'},customer['token'])
        self.assertEqual(late['delay_reason'],'payment_pending')
        cancelled_status,cancelled=call(self.base,'POST',f"/api/orders/{pending['id']}/status",{'status':'CANCELLED'},customer['token'])
        self.assertEqual(cancelled_status,200); self.assertEqual(cancelled['status'],'CANCELLED')

    def test_z_200_order_100_rider_simulation(self):
        try: result=subprocess.run([sys.executable,str(ROOT/'simulator.py'),'--base',self.base],cwd=ROOT,env=self.env,capture_output=True,text=True,timeout=60)
        except subprocess.TimeoutExpired as e:
            c=sqlite3.connect(self.db); diagnostic={'statuses':c.execute('SELECT status,COUNT(*) FROM orders GROUP BY status').fetchall(),'offers':c.execute('SELECT state,COUNT(*) FROM offers GROUP BY state').fetchall(),'riders':c.execute("SELECT COUNT(*),MIN(updated),MAX(updated) FROM actors WHERE role='rider'").fetchall()}; c.close()
            self.fail('simulator timeout; output: '+str(e.stdout)+' '+str(e.stderr)+'; db: '+str(diagnostic)+'\n'+pathlib.Path(self.log_path).read_text(errors='replace')[-5000:])
        self.assertEqual(result.returncode,0,msg=result.stdout+'\n'+result.stderr+'\n'+pathlib.Path(self.log_path).read_text(errors='replace'))
        self.assertIn('Orders created: 200',result.stdout)
        self.assertIn('riders moving: 100',result.stdout)
        self.assertIn('location pings succeeded: 100',result.stdout)
        self.assertIn('location ping errors: 0',result.stdout)

    def test_auth_roles_and_input_validation(self):
        with urllib.request.urlopen(self.base+'/health',timeout=2) as response:
            self.assertEqual(json.loads(response.read()),{'status':'ok'})
        with urllib.request.urlopen(self.base+'/docs',timeout=2) as response:
            self.assertEqual(response.status,200); self.assertIn('text/html',response.headers.get('Content-Type',''))
        with urllib.request.urlopen(self.base+'/openapi.json',timeout=2) as response:
            spec=json.loads(response.read())
        required_paths={'/api/orders','/api/orders/{id}/status','/api/riders/{id}/location','/api/riders/{id}/offers/{offerId}/accept','/api/orders/{id}','/api/orders/{id}/track','/api/eval/actors','/api/riders/{id}/offers','/api/payments/webhook','/api/support/ask'}
        self.assertTrue(required_paths.issubset(spec['paths']))
        _,actors=call(self.base,'POST','/api/eval/actors',{'riders':1,'restaurants':1,'customers':1,'near':{'lat':35,'lng':-120}})
        restaurant=actors['restaurants'][0]; customer=actors['customers'][0]
        self.assertEqual(set(actors['riders'][0]),{'id','token','capacity'})
        self.assertEqual(set(restaurant),{'id','token'}); self.assertEqual(set(customer),{'id','token'})
        status,unauthorized=call(self.base,'POST','/api/orders',{})
        self.assertEqual(status,401); self.assertEqual(set(unauthorized),{'error'})
        self.assertEqual(set(unauthorized['error']),{'code','message'})
        status,forbidden=call(self.base,'POST','/api/orders',{'restaurant_id':restaurant['id'],'lat':35,'lng':-120,'total':1},restaurant['token'],{'Idempotency-Key':'wrong-role'})
        self.assertEqual(status,403); self.assertEqual(forbidden['error']['code'],'FORBIDDEN')
        status,invalid=call(self.base,'POST','/api/orders',{'restaurant_id':restaurant['id'],'lat':91,'lng':-120,'total':1},customer['token'],{'Idempotency-Key':'invalid-location'})
        self.assertEqual(status,400); self.assertEqual(invalid['error']['code'],'VALIDATION_ERROR')
        _,order=call(self.base,'POST','/api/orders',{'restaurant_id':restaurant['id'],'lat':35,'lng':-120,'total':1},customer['token'],{'Idempotency-Key':'admin-read'})
        track_status,track_error=call(self.base,'GET',f"/api/orders/{order['id']}/track",token=actors['riders'][0]['token'])
        self.assertEqual(track_status,403); self.assertEqual(track_error['error']['code'],'FORBIDDEN')
        admin_token=server.token_for('audit-admin','admin')
        admin_status,_=call(self.base,'POST','/api/support/ask',{'order_id':order['id'],'question':'where is my order?'},admin_token)
        self.assertEqual(admin_status,200)

    def test_silent_rider_is_not_offered_after_sixty_seconds(self):
        _,actors=call(self.base,'POST','/api/eval/actors',{'riders':1,'restaurants':1,'customers':1,'near':{'lat':35,'lng':-120}})
        rider=actors['riders'][0]; restaurant=actors['restaurants'][0]; customer=actors['customers'][0]
        status,order=call(self.base,'POST','/api/orders',{'restaurant_id':restaurant['id'],'lat':35,'lng':-120,'total':7},customer['token'],{'Idempotency-Key':'silent-rider'})
        self.assertEqual(status,201)
        body={'id':'silent-'+uuid.uuid4().hex,'type':'payment.succeeded','data':{'order_id':order['id'],'amount':7}}
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra=payment_signature(body))[0],200)
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'ACCEPTED'},restaurant['token'])[0],200)
        c=sqlite3.connect(self.db); c.execute('UPDATE actors SET updated=? WHERE id=?',(time.time()-61,rider['id'])); c.commit(); c.close()
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])[0],200)
        time.sleep(1)
        _,offers=call(self.base,'GET',f"/api/riders/{rider['id']}/offers",token=rider['token'])
        self.assertEqual(offers['offers'],[])

    def test_expired_offer_retries_next_rider_and_rejects_late_acceptance(self):
        _,actors=call(self.base,'POST','/api/eval/actors',{'riders':2,'restaurants':1,'customers':1,'near':{'lat':80,'lng':150},'rider_capacity':1})
        riders=actors['riders']; restaurant=actors['restaurants'][0]; customer=actors['customers'][0]
        status,order=call(self.base,'POST','/api/orders',{'restaurant_id':restaurant['id'],'lat':80,'lng':150,'total':10},customer['token'],{'Idempotency-Key':'expiry-check'})
        self.assertEqual(status,201)
        body={'id':'expiry-'+uuid.uuid4().hex,'type':'payment.succeeded','data':{'order_id':order['id'],'amount':10}}
        self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra=payment_signature(body))[0],200)
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'ACCEPTED'},restaurant['token'])[0],200)
        self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])[0],200)
        first=None; first_rider=None
        deadline=time.time()+5
        while time.time()<deadline and first is None:
            for rider in riders:
                _,result=call(self.base,'GET',f"/api/riders/{rider['id']}/offers",token=rider['token'])
                if result['offers']:
                    first=result['offers'][0]; first_rider=rider; break
            if first is None: time.sleep(.05)
        self.assertIsNotNone(first)
        c=sqlite3.connect(self.db); c.execute('UPDATE offers SET expires=? WHERE id=?',(time.time()-1,first['offer_id'])); c.commit(); c.close()
        next_rider=next(rider for rider in riders if rider['id']!=first_rider['id'])
        second=None; deadline=time.time()+5
        while time.time()<deadline and second is None:
            _,result=call(self.base,'GET',f"/api/riders/{next_rider['id']}/offers",token=next_rider['token'])
            second=next((offer for offer in result['offers'] if offer['order_id']==order['id']),None)
            if second is None: time.sleep(.05)
        self.assertIsNotNone(second,'expired offer was not advanced to the next rider')
        late_status,late=call(self.base,'POST',f"/api/riders/{first_rider['id']}/offers/{first['offer_id']}/accept",{},first_rider['token'])
        self.assertEqual(late_status,409); self.assertEqual(late['error']['code'],'OFFER_EXPIRED')
        cancel_status,cancelled=call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'CANCELLED'},customer['token'])
        self.assertEqual(cancel_status,200); self.assertEqual(cancelled['status'],'CANCELLED')
        c=sqlite3.connect(self.db); closed=c.execute("SELECT state FROM offers WHERE id=?",(second['offer_id'],)).fetchone()[0]; c.close()
        self.assertEqual(closed,'CLOSED')
        closed_status,closed_error=call(self.base,'POST',f"/api/riders/{next_rider['id']}/offers/{second['offer_id']}/accept",{},next_rider['token'])
        self.assertEqual(closed_status,409); self.assertEqual(closed_error['error']['code'],'OFFER_EXPIRED')

    def test_two_nearby_orders_share_one_capacity_safe_batch(self):
        _,actors=call(self.base,'POST','/api/eval/actors',{'riders':1,'restaurants':1,'customers':2,'near':{'lat':35,'lng':-120},'rider_capacity':2})
        rider=actors['riders'][0]; restaurant=actors['restaurants'][0]
        orders=[]
        for index,customer in enumerate(actors['customers']):
            status,order=call(self.base,'POST','/api/orders',{'restaurant_id':restaurant['id'],'lat':35+index*0.0002,'lng':-120,'total':12},customer['token'],{'Idempotency-Key':f'batch-{index}'})
            self.assertEqual(status,201)
            body={'id':'batch-payment-'+uuid.uuid4().hex,'type':'payment.succeeded','data':{'order_id':order['id'],'amount':12}}
            self.assertEqual(call(self.base,'POST','/api/payments/webhook',body,extra=payment_signature(body))[0],200)
            self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'ACCEPTED'},restaurant['token'])[0],200)
            orders.append((order,customer))
        for order,_ in orders:
            self.assertEqual(call(self.base,'POST',f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])[0],200)
        batch=None; deadline=time.time()+5
        while time.time()<deadline:
            c=sqlite3.connect(self.db)
            rows=c.execute('SELECT order_id,batch_id,rider_id FROM offers WHERE order_id IN (?,?) AND state="OPEN" AND expires>? ORDER BY order_id',(orders[0][0]['id'],orders[1][0]['id'],time.time())).fetchall(); c.close()
            if len(rows)==2 and rows[0][1] and rows[0][1]==rows[1][1] and rows[0][2]==rider['id']:
                batch=rows; break
            time.sleep(.05)
        self.assertIsNotNone(batch,f'nearby READY orders were not offered as one batch; offers={rows}; logs={pathlib.Path(self.log_path).read_text(errors="replace")[-2000:]}')
        _,offer_list=call(self.base,'GET',f"/api/riders/{rider['id']}/offers",token=rider['token'])
        self.assertEqual(len([offer for offer in offer_list['offers'] if offer['order_id'] in {item[0]['id'] for item in orders}]),2)
        self.assertTrue(all(set(offer)=={'offer_id','order_id'} for offer in offer_list['offers']))
        for offer in offer_list['offers']:
            if offer['order_id'] in {item[0]['id'] for item in orders}:
                status,result=call(self.base,'POST',f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",{},rider['token'])
                self.assertEqual(status,200); self.assertTrue(result['accepted'])
        for order,customer in orders:
            status,stored=call(self.base,'GET',f"/api/orders/{order['id']}",token=customer['token'])
            self.assertEqual(status,200); self.assertEqual(stored['rider_id'],rider['id'])
        c=sqlite3.connect(self.db); active=c.execute("SELECT COUNT(*) FROM orders WHERE rider_id=? AND status IN ('ACCEPTED','READY','PICKED_UP')",(rider['id'],)).fetchone()[0]; c.close()
        self.assertEqual(active,2); self.assertLessEqual(active,rider['capacity'])


class DispatchBenchmark(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(); cls.db=str(pathlib.Path(cls.tmp.name)/'dispatch.sqlite3')
        cls.log_path=str(pathlib.Path(cls.tmp.name)/'server.log'); cls.log_file=open(cls.log_path,'w+')
        with socket.socket() as s: s.bind(('127.0.0.1',0)); cls.port=s.getsockname()[1]
        cls.base=f'http://127.0.0.1:{cls.port}'; cls.env=local_env(cls.port,cls.db)
        cls.proc=subprocess.Popen([sys.executable,str(ROOT/'server.py')],cwd=ROOT,env=cls.env,stdout=cls.log_file,stderr=subprocess.STDOUT)
        for _ in range(100):
            try:
                with urllib.request.urlopen(cls.base+'/docs',timeout=.2): break
            except Exception: time.sleep(.05)
        else: raise RuntimeError('API did not start')

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate(); cls.proc.wait(timeout=5); cls.log_file.close(); cls.tmp.cleanup()

    def test_300_order_dispatch_benchmark(self):
        result=subprocess.run([sys.executable,str(ROOT/'simulator.py'),'--base',self.base,'--dispatch','--orders','300','--riders','100'],cwd=ROOT,env=self.env,capture_output=True,text=True,timeout=150)
        self.assertEqual(result.returncode,0,msg=result.stdout+'\n'+result.stderr+'\n'+pathlib.Path(self.log_path).read_text(errors='replace')[-5000:])
        self.assertIn('Offers assigned: 300/300',result.stdout)

    def test_300_order_accepted_assignment_benchmark(self):
        result=subprocess.run([sys.executable,str(ROOT/'simulator.py'),'--base',self.base,'--accept','--orders','300','--riders','100'],cwd=ROOT,env=self.env,capture_output=True,text=True,timeout=240)
        self.assertEqual(result.returncode,0,msg=result.stdout+'\n'+result.stderr+'\n'+pathlib.Path(self.log_path).read_text(errors='replace')[-5000:])
        self.assertIn('persisted rider assignments: 300/300',result.stdout)
        self.assertIn('unique assigned orders: 300',result.stdout)
        self.assertIn('duplicate assignments: 0',result.stdout)
        self.assertIn('max rider load: 3/3',result.stdout)
        self.assertIn('capacity violations: 0',result.stdout)
        self.assertIn('location ping errors: 0',result.stdout)
        self.assertIn('network errors: 0',result.stdout)
        self.assertIn('watcher errors: []',result.stdout)

class ConfigValidation(unittest.TestCase):
    def test_startup_rejects_missing_or_weak_configuration(self):
        original=(server.JWT_SECRET,server.WEBHOOK_SECRET,server.RATE_LIMIT_PER_MINUTE)
        try:
            server.JWT_SECRET=b'short'
            server.WEBHOOK_SECRET=b'configured'
            server.RATE_LIMIT_PER_MINUTE=1
            with self.assertRaisesRegex(RuntimeError,'JWT_SECRET'):
                server.validate_config()
            server.JWT_SECRET=b'x'*32
            server.WEBHOOK_SECRET=b''
            with self.assertRaisesRegex(RuntimeError,'WEBHOOK_SECRET'):
                server.validate_config()
            server.WEBHOOK_SECRET=b'configured'
            server.RATE_LIMIT_PER_MINUTE=0
            with self.assertRaisesRegex(RuntimeError,'RATE_LIMIT_PER_MINUTE'):
                server.validate_config()
        finally:
            server.JWT_SECRET,server.WEBHOOK_SECRET,server.RATE_LIMIT_PER_MINUTE=original

class RateLimit(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(); cls.db=str(pathlib.Path(cls.tmp.name)/'rate.sqlite3')
        cls.log_file=open(pathlib.Path(cls.tmp.name)/'server.log','w+')
        with socket.socket() as s: s.bind(('127.0.0.1',0)); cls.port=s.getsockname()[1]
        cls.base=f'http://127.0.0.1:{cls.port}'; env=local_env(cls.port,cls.db,'1')
        cls.proc=subprocess.Popen([sys.executable,str(ROOT/'server.py')],cwd=ROOT,env=env,stdout=cls.log_file,stderr=subprocess.STDOUT)
        for _ in range(100):
            try:
                with urllib.request.urlopen(cls.base+'/docs',timeout=.2): break
            except Exception: time.sleep(.05)
        else: raise RuntimeError('Rate-limit API did not start')

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate(); cls.proc.wait(timeout=5); cls.log_file.close(); cls.tmp.cleanup()

    def test_post_limit_returns_consistent_error(self):
        self.assertEqual(call(self.base,'POST','/api/orders',{})[0],401)
        status,result=call(self.base,'POST','/api/orders',{})
        self.assertEqual(status,429)
        self.assertEqual(result['error']['code'],'RATE_LIMITED')
        self.assertEqual(set(result['error']),{'code','message'})

class SurgePriority(unittest.TestCase):
    def test_ready_order_surge_uses_local_demand_per_available_rider(self):
        original_db=server.DB; tmp=tempfile.TemporaryDirectory(); server.DB=str(pathlib.Path(tmp.name)/'surge.sqlite3')
        try:
            server.init_db(); c=server.connect(); now=time.time()
            c.execute('INSERT INTO actors(id,role,token,capacity,lat,lng,updated) VALUES(?,?,?,?,?,?,?)',('rider-hot','rider','',2,35,-120,now))
            c.execute('INSERT INTO actors(id,role,token,capacity,lat,lng,updated) VALUES(?,?,?,?,?,?,?)',('rider-cool','rider','',2,40,-70,now))
            for index in range(4):
                c.execute('INSERT INTO orders(id,customer_id,restaurant_id,status,total,lat,lng,created) VALUES(?,?,?,?,?,?,?,?)',(f'hot-{index}',f'customer-{index}','restaurant','READY',10,35+index*0.0001,-120,now))
            c.execute('INSERT INTO orders(id,customer_id,restaurant_id,status,total,lat,lng,created) VALUES(?,?,?,?,?,?,?,?)',('cool-0','customer-cool','restaurant','READY',10,40,-70,now))
            c.commit(); c.close()
            self.assertGreater(server.surge_score('hot-0'),server.surge_score('cool-0'))
            self.assertEqual(server.prioritize_orders(['cool-0','hot-0'])[0],'hot-0')
        finally:
            server.DB=original_db; tmp.cleanup()

if __name__=='__main__': unittest.main()
