"""Dispatch load driver: 200 orders and 100 moving riders by default."""
import argparse, concurrent.futures, hashlib, hmac, json, random, threading, time, urllib.error, urllib.request

SECRET='whsec_aiopen_r2_test'
def request(base,method,path,data=None,token=None,headers=None):
    payload=json.dumps(data,separators=(',',':')).encode() if data is not None else None
    h={'Content-Type':'application/json',**(headers or {})}
    if token: h['Authorization']='Bearer '+token
    req=urllib.request.Request(base+path,data=payload,headers=h,method=method)
    with urllib.request.urlopen(req,timeout=45) as res:
        body=res.read()
        return json.loads(body) if body and 'json' in res.headers.get('Content-Type','') else body

def post(base,path,data,token=None,headers=None): return request(base,'POST',path,data,token,headers)
def signed_payment(base,oid,total):
    body={'id':'sim-'+oid,'type':'payment.succeeded','data':{'order_id':oid,'amount':total}}
    raw=json.dumps(body,separators=(',',':')).encode(); stamp=int(time.time())
    sig=hmac.new(SECRET.encode(),str(stamp).encode()+b'.'+raw,hashlib.sha256).hexdigest()
    return request(base,'POST','/api/payments/webhook',body,headers={'X-Signature':f't={stamp},v1={sig}'})

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--base',default='http://localhost:8000'); ap.add_argument('--orders',type=int,default=200); ap.add_argument('--riders',type=int,default=100); ap.add_argument('--dispatch',action='store_true',help='also pay, mark ready and verify offers'); args=ap.parse_args(); base=args.base.rstrip('/'); started=time.time()
    capacity=max(2,(args.orders+args.riders-1)//args.riders)
    actors=post(base,'/api/eval/actors',{'riders':args.riders,'restaurants':1,'customers':args.orders,'near':{'lat':40.7128,'lng':-74.0060},'rider_capacity':capacity})
    print(f"Actors provisioned: {args.riders} riders, {args.orders} customers",flush=True)
    riders=actors['riders']; restaurant=actors['restaurants'][0]; customers=actors['customers']
    stop=threading.Event()
    def move(r):
        while not stop.is_set():
            try: post(base,f"/api/riders/{r['id']}/location",{'lat':40.7128+random.uniform(-.02,.02),'lng':-74.0060+random.uniform(-.02,.02)},r['token'])
            except Exception: pass
            stop.wait(5)
    for rider in riders: threading.Thread(target=move,args=(rider,),daemon=True).start()
    assigned={}; assignment_lock=threading.Lock(); monitor_stop=threading.Event(); deadline=time.time()+120
    def poll_one(rider):
        try: return rider,request(base,'GET',f"/api/riders/{rider['id']}/offers",token=rider['token'])['offers']
        except Exception: return rider,[]
    def monitor_offers():
        with concurrent.futures.ThreadPoolExecutor(max_workers=min(10,len(riders))) as pool:
            while not monitor_stop.is_set() and time.time()<deadline:
                for rider,offers in pool.map(poll_one,riders):
                    with assignment_lock:
                        for offer in offers: assigned.setdefault(offer['order_id'],rider['id'])
                if len(assigned)>=args.orders: break
                time.sleep(.1)
    monitor=threading.Thread(target=monitor_offers,daemon=True) if args.dispatch else None
    if monitor: monitor.start()
    def create(i):
        customer=customers[i]; key=f"sim-{time.time_ns()}-{i}"
        order=post(base,'/api/orders',{'restaurant_id':restaurant['id'],'lat':40.7128+random.uniform(-.01,.01),'lng':-74.0060+random.uniform(-.01,.01),'total':18.5},customer['token'],{'Idempotency-Key':key})
        if args.dispatch:
            signed_payment(base,order['id'],order['total'])
            post(base,f"/api/orders/{order['id']}/status",{'status':'ACCEPTED'},restaurant['token'])
            post(base,f"/api/orders/{order['id']}/status",{'status':'READY'},restaurant['token'])
        return order['id']
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool: order_ids=list(pool.map(create,range(args.orders)))
    print(f"Orders paid and ready: {len(order_ids)}",flush=True)
    if monitor:
        monitor.join(max(0,deadline-time.time()))
        monitor_stop.set(); monitor.join(timeout=2)
    stop.set()
    if args.dispatch:
        print(f"Offers assigned: {len(assigned)}/{len(order_ids)}; riders: {len(riders)}; duplicate order offers: {len(order_ids)-len(assigned)}; elapsed: {time.time()-started:.1f}s")
        if len(assigned)!=len(order_ids): raise SystemExit('Not every order received a dispatch offer within 120 seconds')
    else: print(f"Orders created: {len(order_ids)}; riders moving: {len(riders)}; elapsed: {time.time()-started:.1f}s")

if __name__=='__main__': main()
