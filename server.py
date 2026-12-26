"""Tomato Live dispatch API. Python 3.11+, standard library only."""
from __future__ import annotations
import base64, hashlib, hmac, json, math, os, queue, signal, sqlite3, threading, time, uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

DB = os.environ.get("TOMATO_DB", "tomato.sqlite3")
JWT_SECRET = os.environ.get("JWT_SECRET", "").encode()
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "").encode()
EVAL_ENABLED = os.environ.get("ENABLE_EVAL_ACTORS", "false").lower() == "true"
RATE_LIMIT_PER_MINUTE = int(os.environ.get('RATE_LIMIT_PER_MINUTE','120'))
CORS_ORIGIN = os.environ.get('CORS_ORIGIN', '')
BATCH_WINDOW_SECONDS = 0.5
BATCH_RADIUS_METERS = 1000
SURGE_RADIUS_METERS = 2000
dispatch_queue: queue.Queue[str | None] = queue.Queue()
worker_stop = threading.Event()
rate_lock = threading.Lock()
rate_hits: dict[str, list[float]] = {}
next_rate_cleanup = 0.0

def validate_config():
    if len(JWT_SECRET) < 32:
        raise RuntimeError("JWT_SECRET must contain at least 32 bytes")
    if not WEBHOOK_SECRET:
        raise RuntimeError("WEBHOOK_SECRET must be set")
    if RATE_LIMIT_PER_MINUTE < 1:
        raise RuntimeError("RATE_LIMIT_PER_MINUTE must be positive")

def connect():
    c = sqlite3.connect(DB, timeout=30, check_same_thread=False)
    c.execute('PRAGMA busy_timeout=30000')
    c.row_factory = sqlite3.Row
    c.execute("PRAGMA foreign_keys=ON")
    return c

def init_db():
    os.makedirs(os.path.dirname(os.path.abspath(DB)), exist_ok=True)
    with connect() as c:
        c.execute('PRAGMA journal_mode=WAL')
        c.executescript('''
        CREATE TABLE IF NOT EXISTS actors(id TEXT PRIMARY KEY, role TEXT NOT NULL, token TEXT NOT NULL, capacity INTEGER NOT NULL DEFAULT 2, lat REAL, lng REAL, updated REAL);
        CREATE TABLE IF NOT EXISTS orders(id TEXT PRIMARY KEY, customer_id TEXT NOT NULL, restaurant_id TEXT NOT NULL, status TEXT NOT NULL, total REAL NOT NULL, lat REAL NOT NULL, lng REAL NOT NULL, created REAL NOT NULL, rider_id TEXT, version INTEGER NOT NULL DEFAULT 0, idem_key TEXT, UNIQUE(customer_id,idem_key));
        CREATE TABLE IF NOT EXISTS offers(id TEXT PRIMARY KEY, order_id TEXT NOT NULL REFERENCES orders(id), rider_id TEXT NOT NULL REFERENCES actors(id), expires REAL NOT NULL, state TEXT NOT NULL DEFAULT 'OPEN', batch_id TEXT, UNIQUE(order_id,rider_id));
        CREATE TABLE IF NOT EXISTS payments(event_id TEXT PRIMARY KEY, order_id TEXT NOT NULL, received REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS order_events(order_id TEXT NOT NULL REFERENCES orders(id), seq INTEGER NOT NULL, kind TEXT NOT NULL, payload TEXT NOT NULL, at REAL NOT NULL, PRIMARY KEY(order_id,seq));
        CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status,created);
        CREATE INDEX IF NOT EXISTS idx_orders_dispatch_area ON orders(status,lat,lng);
        CREATE INDEX IF NOT EXISTS idx_offers_rider ON offers(rider_id,state);
        CREATE INDEX IF NOT EXISTS idx_offers_expiry ON offers(state,expires);
        CREATE INDEX IF NOT EXISTS idx_actors_role_updated ON actors(role,updated);
        ''')
        c.execute('DROP INDEX IF EXISTS idx_actors_location')
        offer_columns={row['name'] for row in c.execute('PRAGMA table_info(offers)')}
        if 'batch_id' not in offer_columns:
            c.execute('ALTER TABLE offers ADD COLUMN batch_id TEXT')
        c.execute('CREATE INDEX IF NOT EXISTS idx_offers_batch ON offers(batch_id)')

def token_for(actor_id, role):
    # Standard compact HS256 JWTs; payload is authenticated and expiry checked.
    enc=lambda raw: base64.urlsafe_b64encode(raw).rstrip(b'=').decode()
    header=enc(b'{"alg":"HS256","typ":"JWT"}')
    payload=enc(json.dumps({'sub': actor_id, 'role': role, 'exp': int(time.time())+86400}, separators=(',', ':')).encode())
    signing=f'{header}.{payload}'
    sig=enc(hmac.new(JWT_SECRET,signing.encode(),hashlib.sha256).digest())
    return f'{signing}.{sig}'

def auth(token):
    try:
        header,payload,sig=token.split('.')
        signing=f'{header}.{payload}'
        expected=base64.urlsafe_b64encode(hmac.new(JWT_SECRET,signing.encode(),hashlib.sha256).digest()).rstrip(b'=').decode()
        if not hmac.compare_digest(sig,expected): return None
        dec=lambda value: base64.urlsafe_b64decode(value+'='*((4-len(value)%4)%4))
        if json.loads(dec(header)).get('alg')!='HS256': return None
        d=json.loads(dec(payload))
        if d['exp'] < time.time(): return None
        return d
    except Exception: return None

def emit_many(events):
    if not events:
        return
    c=connect()
    try:
        c.execute('BEGIN IMMEDIATE')
        for order_id,kind,data in events:
            n=c.execute('SELECT COALESCE(MAX(seq),0)+1 FROM order_events WHERE order_id=?',(order_id,)).fetchone()[0]
            now=time.time(); payload={'type':kind,'order_id':order_id,'at':now,**data}
            c.execute('INSERT INTO order_events VALUES(?,?,?,?,?)',(order_id,n,kind,json.dumps(payload),now))
        c.commit()
    except Exception:
        c.rollback()
        raise
    finally:
        c.close()

def emit(order_id, kind, data):
    emit_many([(order_id,kind,data)])

def limited(ip):
    global next_rate_cleanup
    now=time.time()
    with rate_lock:
        if now>=next_rate_cleanup:
            for subject,hits in list(rate_hits.items()):
                recent=[hit for hit in hits if now-hit<60]
                if recent:
                    rate_hits[subject]=recent
                else:
                    rate_hits.pop(subject,None)
            next_rate_cleanup=now+60
        hits=[x for x in rate_hits.get(ip,[]) if now-x<60]
        if len(hits)>=RATE_LIMIT_PER_MINUTE: rate_hits[ip]=hits; return True
        hits.append(now); rate_hits[ip]=hits; return False

def tool_lookup_order(order_id):
    c=connect(); row=c.execute('SELECT o.id,o.customer_id,o.restaurant_id,o.status,o.total,o.rider_id,o.created,o.lat,o.lng,a.lat rider_lat,a.lng rider_lng,a.updated rider_updated FROM orders o LEFT JOIN actors a ON a.id=o.rider_id WHERE o.id=?',(order_id,)).fetchone(); c.close()
    return dict(row) if row else None

def tool_classify_delay(order):
    if order['status']=='READY' and not order['rider_id']: return 'rider_unassigned'
    if order['status'] in ('PLACED','ACCEPTED'): return 'restaurant_preparation'
    if order['status']=='PENDING_PAYMENT': return 'payment_pending'
    return 'none'

def distance(a,b,x,y):
    p=math.pi/180; q=math.sin((x-a)*p/2)**2+math.cos(a*p)*math.cos(x*p)*math.sin((y-b)*p/2)**2
    return 6371000*2*math.asin(min(1, math.sqrt(q)))

def surge_score(order_id):
    c=connect()
    try:
        order=c.execute("SELECT lat,lng FROM orders WHERE id=? AND status='READY' AND rider_id IS NULL",(order_id,)).fetchone()
        if not order:
            return 0.0
        now=time.time()
        lat_delta=SURGE_RADIUS_METERS/111320
        lng_delta=SURGE_RADIUS_METERS/(111320*max(0.1,math.cos(math.radians(order['lat']))))
        bounds=(order['lat']-lat_delta,order['lat']+lat_delta,order['lng']-lng_delta,order['lng']+lng_delta)
        demand_rows=c.execute("""SELECT lat,lng FROM orders
            WHERE status='READY' AND rider_id IS NULL AND lat BETWEEN ? AND ? AND lng BETWEEN ? AND ?
            AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=orders.id AND f.state='OPEN' AND f.expires>?)""",(*bounds,now)).fetchall()
        demand=sum(distance(order['lat'],order['lng'],row['lat'],row['lng'])<=SURGE_RADIUS_METERS for row in demand_rows)
        riders=c.execute("""SELECT a.id,a.lat,a.lng,a.capacity,
            (SELECT COUNT(*) FROM orders z WHERE z.rider_id=a.id AND z.status IN ('ACCEPTED','READY','PICKED_UP')) +
            (SELECT COUNT(*) FROM offers f WHERE f.rider_id=a.id AND f.state='OPEN' AND f.expires>?) booked
            FROM actors a WHERE a.role='rider' AND a.updated>? AND a.lat IS NOT NULL
            AND a.lat BETWEEN ? AND ? AND a.lng BETWEEN ? AND ?""",(now,now-60,*bounds)).fetchall()
        supply=sum(row['booked']<row['capacity'] and distance(order['lat'],order['lng'],row['lat'],row['lng'])<=SURGE_RADIUS_METERS for row in riders)
        return demand/max(supply,1)
    finally:
        c.close()

def prioritize_orders(order_ids):
    return sorted(order_ids,key=surge_score,reverse=True)

def dispatch(order_id):
    """Create a nearest-rider offer, batching up to two nearby same-restaurant orders."""
    c=connect()
    try:
        c.execute('BEGIN IMMEDIATE')
        o=c.execute("SELECT * FROM orders WHERE id=?",(order_id,)).fetchone()
        if not o or o['status']!='READY' or o['rider_id']: c.rollback(); return
        now=time.time()
        c.execute("UPDATE offers SET state='EXPIRED' WHERE order_id=? AND state='OPEN' AND expires<=?",(order_id,now))
        pending=c.execute("SELECT 1 FROM offers WHERE order_id=? AND state='OPEN' AND expires>? LIMIT 1",(order_id,now)).fetchone()
        if pending: c.commit(); return
        restaurant=c.execute("SELECT lat,lng FROM actors WHERE id=? AND role='restaurant'",(o['restaurant_id'],)).fetchone()
        origin=(restaurant['lat'],restaurant['lng']) if restaurant and restaurant['lat'] is not None else (o['lat'],o['lng'])
        lat_delta=BATCH_RADIUS_METERS/111320
        lng_delta=BATCH_RADIUS_METERS/(111320*max(0.1,math.cos(math.radians(o['lat']))))
        nearby=c.execute("""SELECT * FROM orders
            WHERE restaurant_id=? AND status='READY' AND rider_id IS NULL
            AND lat BETWEEN ? AND ? AND lng BETWEEN ? AND ?
            AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=orders.id AND f.state='OPEN' AND f.expires>?)""",
            (o['restaurant_id'],o['lat']-lat_delta,o['lat']+lat_delta,o['lng']-lng_delta,o['lng']+lng_delta,now)).fetchall()
        companions=sorted((row for row in nearby if row['id']!=order_id and distance(o['lat'],o['lng'],row['lat'],row['lng'])<=BATCH_RADIUS_METERS),key=lambda row:distance(o['lat'],o['lng'],row['lat'],row['lng']))
        batch_orders=[o,*companions[:1]]
        order_ids=[row['id'] for row in batch_orders]
        placeholders=','.join('?' for _ in order_ids)
        previous_offers={}
        for row in c.execute(f"SELECT order_id,rider_id FROM offers WHERE order_id IN ({placeholders})",order_ids).fetchall():
            previous_offers.setdefault(row['order_id'],set()).add(row['rider_id'])
        riders=c.execute("SELECT a.*, (SELECT COUNT(*) FROM orders z WHERE z.rider_id=a.id AND z.status IN ('ACCEPTED','READY','PICKED_UP')) + (SELECT COUNT(*) FROM offers f WHERE f.rider_id=a.id AND f.state='OPEN' AND f.expires>?) booked FROM actors a WHERE a.role='rider' AND a.updated>? AND a.lat IS NOT NULL",(now,now-60)).fetchall()
        candidates=sorted(((distance(origin[0],origin[1],r['lat'],r['lng']),r) for r in riders if r['booked']<r['capacity'] and r['id'] not in previous_offers.get(order_id,set())),key=lambda item:item[0])
        for meters,r in candidates:
            if meters>10000: break
            slots=r['capacity']-r['booked']
            selected=[batch_orders[0]]
            if slots>1:
                selected.extend(row for row in batch_orders[1:] if r['id'] not in previous_offers.get(row['id'],set()))
            selected=selected[:slots]
            batch_id=uuid.uuid4().hex if len(selected)>1 else None
            created=[]
            c.execute('SAVEPOINT rider_batch')
            try:
                for selected_order in selected:
                    offer=uuid.uuid4().hex
                    inserted=c.execute("INSERT OR IGNORE INTO offers(id,order_id,rider_id,expires,batch_id) VALUES(?,?,?,?,?)",(offer,selected_order['id'],r['id'],time.time()+30,batch_id)).rowcount
                    if inserted:
                        created.append((selected_order['id'],offer))
                if not any(created_order==order_id for created_order,_ in created):
                    c.execute('ROLLBACK TO rider_batch')
                    c.execute('RELEASE rider_batch')
                    continue
                c.execute('RELEASE rider_batch')
                c.commit()
                expires_at=time.time()+30
                emit_many([(created_order,'offer_created',{'offer_id':offer,'rider_id':r['id'],'expires_at':expires_at}) for created_order,offer in created])
                return
            except sqlite3.IntegrityError: c.rollback(); c.execute('BEGIN IMMEDIATE')
    finally: c.close()

def worker():
    pending={}
    dispatch_at=None
    next_expiry_scan=0.0
    while not worker_stop.is_set():
        timeout=0.25
        if dispatch_at is not None:
            timeout=max(0,min(timeout,dispatch_at-time.monotonic()))
        try:
            try:
                oid=dispatch_queue.get(timeout=timeout)
            except queue.Empty:
                oid=None
            if oid is None and worker_stop.is_set():
                break
            if oid is not None:
                pending.setdefault(oid,None)
                dispatch_queue.task_done()
                if dispatch_at is None:
                    dispatch_at=time.monotonic()+BATCH_WINDOW_SECONDS
            now=time.monotonic()
            if now>=next_expiry_scan:
                c=connect()
                expired=c.execute("SELECT DISTINCT order_id FROM offers WHERE state='OPEN' AND expires<=?",(time.time(),)).fetchall()
                if expired:
                    c.execute("UPDATE offers SET state='EXPIRED' WHERE state='OPEN' AND expires<=?",(time.time(),))
                    for row in expired:
                        pending.setdefault(row['order_id'],None)
                    if dispatch_at is None:
                        dispatch_at=time.monotonic()+BATCH_WINDOW_SECONDS
                c.commit(); c.close()
                next_expiry_scan=now+0.5
            if pending and dispatch_at is not None and time.monotonic()>=dispatch_at:
                order_ids=prioritize_orders(list(pending))
                pending.clear(); dispatch_at=None
                for oid in order_ids:
                    dispatch(oid)
        except Exception as e:
            print('dispatch error:',e,flush=True)

class Handler(BaseHTTPRequestHandler):
    server_version='TomatoLive/1.0'
    def log_message(self,*args): pass
    def send_json(self,code,obj):
        b=json.dumps(obj).encode(); self.send_response(code); self.send_header('Content-Type','application/json'); self.send_header('Content-Length',str(len(b)))
        if CORS_ORIGIN: self.send_header('Access-Control-Allow-Origin',CORS_ORIGIN)
        self.end_headers(); self.wfile.write(b)
    def send_html(self,code,html):
        b=html.encode(); self.send_response(code); self.send_header('Content-Type','text/html; charset=utf-8'); self.send_header('Content-Length',str(len(b)))
        if CORS_ORIGIN: self.send_header('Access-Control-Allow-Origin',CORS_ORIGIN)
        self.end_headers(); self.wfile.write(b)
    def body(self):
        n=int(self.headers.get('Content-Length','0'))
        if n>1_000_000: raise ValueError('body too large')
        self.raw_body=self.rfile.read(n) or b'{}'
        return json.loads(self.raw_body)
    def actor(self,roles=None):
        a=auth(self.headers.get('Authorization','').removeprefix('Bearer '))
        if not a: raise PermissionError('unauthorized')
        if roles and a['role'] not in roles: raise PermissionError('forbidden')
        return a
    def do_OPTIONS(self):
        self.send_response(204)
        if CORS_ORIGIN: self.send_header('Access-Control-Allow-Origin',CORS_ORIGIN)
        self.send_header('Access-Control-Allow-Headers','Authorization,Content-Type,Idempotency-Key,X-Signature'); self.send_header('Access-Control-Allow-Methods','GET,POST,OPTIONS'); self.end_headers()
    def do_POST(self):
        p=urlparse(self.path).path
        try:
            subject=self.client_address[0]
            bearer=auth(self.headers.get('Authorization','').removeprefix('Bearer '))
            if bearer: subject='actor:'+bearer['sub']
            if limited(subject): return self.send_json(429,{'error':{'code':'RATE_LIMITED','message':'too many requests'}})
            b=self.body()
            if p=='/api/eval/actors':
                if not EVAL_ENABLED: return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'not found'}})
                counts=[int(b.get(k,0)) for k in ('riders','restaurants','customers')]
                capacity=int(b.get('rider_capacity',2)); near=b.get('near',{}); lat=float(near.get('lat',0)); lng=float(near.get('lng',0))
                if any(x<0 or x>1000 for x in counts) or capacity<1 or capacity>100 or not all(map(math.isfinite,(lat,lng))) or not(-90<=lat<=90 and -180<=lng<=180): return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'invalid actor counts, capacity or coordinates'}})
                result={'riders':[],'restaurants':[],'customers':[]}; c=connect()
                for role,key in [('rider','riders'),('restaurant','restaurants'),('customer','customers')]:
                    count=max(0,min(1000,int(b.get(key,0))))
                    for _ in range(count):
                        aid=uuid.uuid4().hex; cap=capacity if role=='rider' else 2
                        c.execute('INSERT INTO actors(id,role,token,capacity,lat,lng,updated) VALUES(?,?,?,?,?,?,?)',(aid,role,'',cap,None,None,None)); tok=token_for(aid,role); c.execute('UPDATE actors SET token=? WHERE id=?',(tok,aid)); result[key].append({'id':aid,'token':tok,'capacity':cap} if role=='rider' else {'id':aid,'token':tok})
                c.execute("UPDATE actors SET lat=?,lng=?,updated=? WHERE role IN ('rider','restaurant') AND lat IS NULL",(lat,lng,time.time())); c.commit(); c.close(); return self.send_json(201,result)
            if p=='/api/payments/webhook':
                raw=self.raw_body; sig=self.headers.get('X-Signature',''); parts=dict(x.split('=',1) for x in sig.split(',') if '=' in x)
                try: stamp=int(parts['t']); supplied=parts['v1']
                except Exception: return self.send_json(401,{'error':{'code':'BAD_SIGNATURE','message':'invalid signature'}})
                expected=hmac.new(WEBHOOK_SECRET,str(stamp).encode()+b'.'+raw,hashlib.sha256).hexdigest()
                if abs(time.time()-stamp)>300 or not hmac.compare_digest(expected,supplied): return self.send_json(401,{'error':{'code':'BAD_SIGNATURE','message':'invalid signature'}})
                if b.get('type')!='payment.succeeded' or not isinstance(b.get('id'),str) or not isinstance(b.get('data'),dict): return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'invalid payment event'}})
                c=connect(); changed=0
                try:
                    c.execute('BEGIN IMMEDIATE')
                    inserted=c.execute('INSERT OR IGNORE INTO payments VALUES(?,?,?)',(b['id'],b['data']['order_id'],time.time())).rowcount
                    if not inserted:
                        prior=c.execute('SELECT order_id FROM payments WHERE event_id=?',(b['id'],)).fetchone(); c.rollback(); c.close()
                        if prior and prior['order_id']==b['data'].get('order_id'): return self.send_json(200,{'received':True,'duplicate':True})
                        return self.send_json(409,{'error':{'code':'EVENT_ID_REUSED','message':'event id was already used'}})
                    order=c.execute('SELECT total,status FROM orders WHERE id=?',(b['data']['order_id'],)).fetchone()
                    if not order: c.rollback(); c.close(); return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'order not found'}})
                    amount=float(b['data'].get('amount',-1))
                    if not math.isfinite(amount) or abs(amount-order['total'])>0.005: c.rollback(); c.close(); return self.send_json(400,{'error':{'code':'PAYMENT_AMOUNT_MISMATCH','message':'payment amount does not match order'}})
                    if order['status'] not in ('PENDING_PAYMENT','PLACED'):
                        c.rollback(); c.close(); return self.send_json(409,{'error':{'code':'ORDER_NOT_PAYABLE','message':'order is no longer awaiting payment'}})
                    changed=c.execute("UPDATE orders SET status='PLACED',version=version+1 WHERE id=? AND status='PENDING_PAYMENT'",(b['data']['order_id'],)).rowcount
                    c.commit()
                except sqlite3.IntegrityError: c.rollback()
                c.close()
                if changed: emit(b['data']['order_id'],'payment_succeeded',{'status':'PLACED'})
                return self.send_json(200,{'received':True})
            if p=='/api/orders':
                a=self.actor(['customer']); restaurant=b['restaurant_id']; lat=float(b['lat']); lng=float(b['lng']); total=float(b['total'])
                if not restaurant or not all(map(math.isfinite,(lat,lng,total))) or total<0 or not(-90<=lat<=90 and -180<=lng<=180): return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'restaurant_id, valid coordinates and nonnegative total required'}})
                c=connect(); restaurant_row=c.execute("SELECT id FROM actors WHERE id=? AND role='restaurant'",(restaurant,)).fetchone(); c.close()
                if not restaurant_row: return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'restaurant_id is invalid'}})
                key=self.headers.get('Idempotency-Key')
                if not key or len(key)>200: return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'Idempotency-Key required (maximum 200 characters)'}})
                oid=uuid.uuid4().hex; c=connect(); c.execute('INSERT OR IGNORE INTO orders(id,customer_id,restaurant_id,status,total,lat,lng,created,idem_key) VALUES(?,?,?,?,?,?,?,?,?)',(oid,a['sub'],restaurant,'PENDING_PAYMENT',total,lat,lng,time.time(),key)); c.commit(); row=c.execute('SELECT * FROM orders WHERE customer_id=? AND idem_key=?',(a['sub'],key)).fetchone(); c.close(); return self.send_json(201,dict(row))
            if p=='/api/support/ask':
                a=self.actor(['customer','restaurant','rider','admin']); question=str(b.get('question','')).lower(); oid=b.get('order_id')
                if not oid: return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'order_id required'}})
                o=tool_lookup_order(oid)
                if not o: return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'order not found'}})
                if a['role']!='admin' and a['sub'] not in (o['customer_id'],o['restaurant_id'],o['rider_id']): return self.send_json(403,{'error':{'code':'FORBIDDEN','message':'not permitted for this order'}})
                reason=tool_classify_delay(o)
                if 'late' in question or 'delay' in question: answer='Delay reason: '+reason.replace('_',' ')+'. Current order status: '+o['status']+'.'
                else:
                    answer='Order '+oid+' is currently '+o['status']+'.'
                    if o['rider_id'] and o['rider_lat'] is not None:
                        eta=max(60,int(distance(o['rider_lat'],o['rider_lng'],o['lat'],o['lng'])/6))
                        answer+=f" Rider's last reported location is {o['rider_lat']:.5f}, {o['rider_lng']:.5f}; estimated arrival is about {eta//60} minutes."
                    elif o['rider_id']: answer+=' A rider is assigned; their latest location has not arrived yet.'
                    else: answer+=' No rider is assigned yet.'
                return self.send_json(200,{'answer':answer,'order_id':oid,'status':o['status'],'delay_reason':reason,'tool_calls':['lookup_order','classify_delay']})
            if p.startswith('/api/orders/') and p.endswith('/status'):
                a=self.actor(['customer','restaurant','rider']); oid=p.split('/')[-2]; new=b.get('status'); c=connect(); c.execute('BEGIN IMMEDIATE'); o=c.execute('SELECT * FROM orders WHERE id=?',(oid,)).fetchone()
                if not o: c.close(); return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'order not found'}})
                allowed={'PENDING_PAYMENT':{'CANCELLED'},'PLACED':{'ACCEPTED','CANCELLED'},'ACCEPTED':{'READY','CANCELLED'},'READY':{'PICKED_UP','CANCELLED'},'PICKED_UP':{'DELIVERED'}}
                if a['role']=='restaurant' and a['sub']!=o['restaurant_id'] or a['role']=='rider' and a['sub']!=o['rider_id'] or a['role']=='customer' and (new!='CANCELLED' or a['sub']!=o['customer_id']): c.close(); return self.send_json(403,{'error':{'code':'FORBIDDEN','message':'not permitted for this order'}})
                if new not in allowed.get(o['status'],set()) or a['role']=='rider' and new=='CANCELLED': c.close(); return self.send_json(409,{'error':{'code':'INVALID_TRANSITION','message':'illegal order status transition'}})
                changed=c.execute('UPDATE orders SET status=?,version=version+1 WHERE id=? AND version=?',(new,oid,o['version'])).rowcount
                if not changed: c.rollback(); c.close(); return self.send_json(409,{'error':{'code':'CONCURRENT_UPDATE','message':'order changed concurrently'}})
                if new=='CANCELLED': c.execute("UPDATE offers SET state='CLOSED' WHERE order_id=? AND state='OPEN'",(oid,))
                c.commit(); c.close(); emit(oid,'status',{'status':new});
                if new=='READY': dispatch_queue.put(oid)
                elif new=='DELIVERED':
                    c=connect(); waiting=c.execute("SELECT id FROM orders o WHERE status='READY' AND rider_id IS NULL AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.state='OPEN') LIMIT 20").fetchall(); c.close()
                    for row in waiting: dispatch_queue.put(row['id'])
                return self.send_json(200,{'id':oid,'status':new,'total':o['total']})
            if p.startswith('/api/riders/') and p.endswith('/location'):
                a=self.actor(['rider']); rid=p.split('/')[-2]
                if rid!=a['sub']: return self.send_json(403,{'error':{'code':'FORBIDDEN','message':'rider mismatch'}})
                lat=float(b['lat']); lng=float(b['lng'])
                if not all(map(math.isfinite,(lat,lng))) or not(-90<=lat<=90 and -180<=lng<=180): return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'invalid coordinates'}})
                c=connect(); prior=c.execute('SELECT updated FROM actors WHERE id=?',(rid,)).fetchone(); rejoined=not prior or prior['updated'] is None or prior['updated']<time.time()-60
                c.execute('UPDATE actors SET lat=?,lng=?,updated=? WHERE id=?',(lat,lng,time.time(),rid)); c.commit()
                ready=c.execute("SELECT id FROM orders o WHERE status='READY' AND rider_id IS NULL AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.state='OPEN') LIMIT 20").fetchall() if rejoined else []
                c.close()
                for order in ready: dispatch_queue.put(order['id'])
                return self.send_json(200,{'updated':True})
            if '/offers/' in p and p.endswith('/accept'):
                a=self.actor(['rider']); parts=p.split('/'); rid,offer_id=parts[3],parts[5]
                if rid!=a['sub']: return self.send_json(403,{'error':{'code':'FORBIDDEN','message':'rider mismatch'}})
                c=connect(); c.execute('BEGIN IMMEDIATE'); offer=c.execute('SELECT * FROM offers WHERE id=? AND rider_id=?',(offer_id,rid)).fetchone()
                if not offer or offer['state']!='OPEN' or offer['expires']<=time.time(): c.rollback(); c.close(); return self.send_json(409,{'error':{'code':'OFFER_EXPIRED','message':'offer expired or unavailable'}})
                active=c.execute("SELECT COUNT(*) FROM orders WHERE rider_id=? AND status IN ('ACCEPTED','READY','PICKED_UP')",(rid,)).fetchone()[0]; cap=c.execute('SELECT capacity FROM actors WHERE id=?',(rid,)).fetchone()[0]
                if active>=cap: c.rollback(); c.close(); return self.send_json(409,{'error':{'code':'CAPACITY','message':'rider at capacity'}})
                c.execute("UPDATE orders SET rider_id=?,version=version+1 WHERE id=? AND status='READY' AND rider_id IS NULL",(rid,offer['order_id']))
                if c.total_changes<1: c.rollback(); c.close(); return self.send_json(409,{'error':{'code':'ALREADY_ASSIGNED','message':'order already assigned'}})
                c.execute("UPDATE offers SET state='ACCEPTED' WHERE id=?",(offer_id,)); c.execute("UPDATE offers SET state='CLOSED' WHERE order_id=? AND id<>? AND state='OPEN'",(offer['order_id'],offer_id)); c.commit(); c.close(); emit(offer['order_id'],'rider_assigned',{'status':'READY','rider_id':rid}); return self.send_json(200,{'accepted':True,'order_id':offer['order_id']})
            return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'not found'}})
        except PermissionError as e: return self.send_json(401 if str(e)=='unauthorized' else 403,{'error':{'code':str(e).upper(),'message':str(e)}})
        except (ValueError,KeyError,TypeError) as e: return self.send_json(400,{'error':{'code':'VALIDATION_ERROR','message':'invalid request'}})
        except Exception as e: print('request error:',e,flush=True); return self.send_json(500,{'error':{'code':'INTERNAL_ERROR','message':'internal server error'}})
    def do_GET(self):
        p=urlparse(self.path).path
        try:
            if p=='/docs': return self.send_html(200,'<!doctype html><meta charset="utf-8"><title>Tomato Live API</title><h1>Tomato Live API</h1><p>OpenAPI specification: <a href="/openapi.json">/openapi.json</a></p><p>Authenticated JSON API for orders, dispatch, rider locations, offers, payments, tracking, and support.</p>')
            if p=='/health': return self.send_json(200,{'status':'ok'})
            if p=='/openapi.json':
                with open(os.path.join(os.path.dirname(__file__),'openapi.json'),encoding='utf-8') as f: return self.send_json(200,json.load(f))
            if p=='/api/riders/'+p.split('/')[-2]+'/offers':
                a=self.actor(['rider']); rid=p.split('/')[-2]
                if rid!=a['sub']: return self.send_json(403,{'error':{'code':'FORBIDDEN','message':'rider mismatch'}})
                c=connect(); rows=c.execute("SELECT id offer_id,order_id FROM offers WHERE rider_id=? AND state='OPEN' AND expires>? ORDER BY expires",(rid,time.time())).fetchall(); c.close(); return self.send_json(200,{'offers':[dict(x) for x in rows]})
            if p.startswith('/api/orders/') and p.endswith('/track'):
                a=self.actor(['customer','restaurant','rider','admin']); oid=p.split('/')[-2]; c=connect(); order=c.execute('SELECT * FROM orders WHERE id=?',(oid,)).fetchone(); c.close()
                if not order: return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'order not found'}})
                if a['role']!='admin' and a['sub'] not in (order['customer_id'],order['restaurant_id'],order['rider_id']): return self.send_json(403,{'error':{'code':'FORBIDDEN','message':'not permitted for this order'}})
                try: last=int(self.headers.get('Last-Event-ID','0'))
                except ValueError: last=0
                rider_loc=None
                if order['rider_id']:
                    c=connect(); rider_loc=c.execute('SELECT lat,lng,updated FROM actors WHERE id=?',(order['rider_id'],)).fetchone(); c.close()
                last_location_updated=rider_loc['updated'] if rider_loc and rider_loc['updated'] is not None else 0
                self.send_response(200); self.send_header('Content-Type','text/event-stream'); self.send_header('Cache-Control','no-cache'); self.send_header('Connection','keep-alive')
                if CORS_ORIGIN: self.send_header('Access-Control-Allow-Origin',CORS_ORIGIN)
                self.end_headers()
                try:
                    snapshot={'type':'order_snapshot','order_id':oid,'status':order['status'],'rider_id':order['rider_id'],'rider_location':dict(rider_loc) if rider_loc else None,'eta_seconds':max(60,int(distance(rider_loc['lat'],rider_loc['lng'],order['lat'],order['lng'])/6)) if rider_loc and rider_loc['lat'] is not None else None,'total':order['total'],'at':time.time()}
                    self.wfile.write(('event: order_snapshot\ndata: '+json.dumps(snapshot)+'\n\n').encode()); self.wfile.flush()
                    for _ in range(300):
                        c=connect()
                        batch=c.execute("SELECT seq,payload FROM order_events WHERE order_id=? AND seq>? AND kind<>'location' ORDER BY seq LIMIT 100",(oid,last)).fetchall()
                        current=c.execute("""SELECT o.status,o.rider_id,o.lat order_lat,o.lng order_lng,
                            a.lat rider_lat,a.lng rider_lng,a.updated rider_updated
                            FROM orders o LEFT JOIN actors a ON a.id=o.rider_id WHERE o.id=?""",(oid,)).fetchone()
                        c.close()
                        for row in batch: self.wfile.write(('id: %s\ndata: %s\n\n'%(row['seq'],row['payload'])).encode()); self.wfile.flush(); last=row['seq']
                        if current and current['rider_id'] and current['rider_updated'] and current['rider_updated']>last_location_updated:
                            location={'type':'location','order_id':oid,'at':current['rider_updated'],'rider_id':current['rider_id'],'lat':current['rider_lat'],'lng':current['rider_lng'],'eta_seconds':max(60,int(distance(current['rider_lat'],current['rider_lng'],current['order_lat'],current['order_lng'])/6))}
                            self.wfile.write(('event: location\ndata: '+json.dumps(location)+'\n\n').encode()); self.wfile.flush()
                            last_location_updated=current['rider_updated']
                        if not batch: self.wfile.write(b': heartbeat\n\n'); self.wfile.flush()
                        time.sleep(1)
                except (BrokenPipeError,ConnectionResetError,ConnectionAbortedError):
                    return
                return
            if p.startswith('/api/orders/'):
                a=self.actor(['customer','restaurant','rider','admin']); oid=p.split('/')[-1]; c=connect(); o=c.execute('SELECT * FROM orders WHERE id=?',(oid,)).fetchone(); c.close()
                if not o: return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'order not found'}})
                if a['role']!='admin' and a['sub'] not in (o['customer_id'],o['restaurant_id'],o['rider_id']): return self.send_json(403,{'error':{'code':'FORBIDDEN','message':'not permitted for this order'}})
                return self.send_json(200,dict(o))
            return self.send_json(404,{'error':{'code':'NOT_FOUND','message':'not found'}})
        except PermissionError as e: return self.send_json(401 if str(e)=='unauthorized' else 403,{'error':{'code':str(e).upper(),'message':str(e)}})
        except Exception as e: print('request error:',e,flush=True); return self.send_json(500,{'error':{'code':'INTERNAL_ERROR','message':'internal server error'}})

class TomatoHTTPServer(ThreadingHTTPServer):
    request_queue_size=256
    daemon_threads=True
    allow_reuse_address=True

if __name__=='__main__':
    validate_config()
    init_db(); host=os.environ.get('HOST','0.0.0.0'); port=int(os.environ.get('PORT','8000'))
    dispatch_worker=threading.Thread(target=worker,name='tomato-dispatch-worker',daemon=True); dispatch_worker.start()
    httpd=TomatoHTTPServer((host,port),Handler)
    def request_shutdown(_signum,_frame):
        threading.Thread(target=httpd.shutdown,name='tomato-http-shutdown',daemon=True).start()
    signal.signal(signal.SIGTERM,request_shutdown)
    print(f'Tomato Live listening on {host}:{port}',flush=True)
    try: httpd.serve_forever(poll_interval=0.5)
    finally:
        worker_stop.set(); dispatch_queue.put(None); dispatch_worker.join(timeout=35); httpd.server_close()
