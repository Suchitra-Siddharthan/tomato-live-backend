"""Dispatch load driver: 200 orders and 100 moving riders by default."""
import argparse, concurrent.futures, hashlib, hmac, json, os, random, threading, time, urllib.error, urllib.request

WEBHOOK_SECRET=os.environ.get('WEBHOOK_SECRET','')
def request(base,method,path,data=None,token=None,headers=None):
    payload=json.dumps(data,separators=(',',':')).encode() if data is not None else None
    h={'Content-Type':'application/json',**(headers or {})}
    if token: h['Authorization']='Bearer '+token
    req=urllib.request.Request(base+path,data=payload,headers=h,method=method)
    attempts=3 if method=='GET' else 1
    for attempt in range(attempts):
        try:
            with urllib.request.urlopen(req,timeout=45) as res:
                body=res.read()
                return json.loads(body) if body and 'json' in res.headers.get('Content-Type','') else body
        except urllib.error.HTTPError as exc:
            body=exc.read()
            try: detail=json.loads(body)
            except Exception: detail=body.decode(errors='replace')
            raise RuntimeError(f'{method} {path} returned HTTP {exc.code}: {detail}') from exc
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError):
            if attempt+1==attempts: raise
            time.sleep(.2*(2**attempt))

def post(base,path,data,token=None,headers=None): return request(base,'POST',path,data,token,headers)
def signed_payment(base,oid,total):
    if not WEBHOOK_SECRET: raise RuntimeError('WEBHOOK_SECRET must be set to run payment dispatch')
    body={'id':'sim-'+oid,'type':'payment.succeeded','data':{'order_id':oid,'amount':total}}
    raw=json.dumps(body,separators=(',',':')).encode(); stamp=int(time.time())
    sig=hmac.new(WEBHOOK_SECRET.encode(),str(stamp).encode()+b'.'+raw,hashlib.sha256).hexdigest()
    return request(base,'POST','/api/payments/webhook',body,headers={'X-Signature':f't={stamp},v1={sig}'})

def main():
    ap=argparse.ArgumentParser(); ap.add_argument('--base',default='http://localhost:8000'); ap.add_argument('--orders',type=int,default=200); ap.add_argument('--riders',type=int,default=100); ap.add_argument('--dispatch',action='store_true',help='also pay, mark ready and verify offers'); ap.add_argument('--accept',action='store_true',help='accept dispatch offers and verify persisted assignments and rider capacity (implies --dispatch)'); args=ap.parse_args(); base=args.base.rstrip('/'); started=time.time()
    if args.accept: args.dispatch=True
    capacity=max(2,(args.orders+args.riders-1)//args.riders)
    actors=post(base,'/api/eval/actors',{'riders':args.riders,'restaurants':1,'customers':args.orders,'near':{'lat':40.7128,'lng':-74.0060},'rider_capacity':capacity})
    print(f"Actors provisioned: {args.riders} riders, {args.orders} customers",flush=True)
    riders=actors['riders']; restaurant=actors['restaurants'][0]; customers=actors['customers']
    stop=threading.Event()
    ping_lock=threading.Lock(); ping_errors=[]; ping_successes=0
    def move(r):
        nonlocal ping_successes
        while not stop.is_set():
            try:
                post(base,f"/api/riders/{r['id']}/location",{'lat':40.7128+random.uniform(-.02,.02),'lng':-74.0060+random.uniform(-.02,.02)},r['token'])
                with ping_lock: ping_successes+=1
            except Exception as exc:
                with ping_lock: ping_errors.append(str(exc))
            stop.wait(5)
    move_threads=[threading.Thread(target=move,args=(rider,),daemon=True) for rider in riders]
    for thread in move_threads: thread.start()
    assigned={}; in_flight=set(); assignment_lock=threading.Lock(); monitor_stop=threading.Event(); deadline=[None]
    offers_seen=set(); acceptance_attempts=0; accepted_responses=0; rejected={}; network_errors=[]; watcher_errors=[]
    def poll_one(rider):
        try: return rider,request(base,'GET',f"/api/riders/{rider['id']}/offers",token=rider['token'])['offers']
        except Exception: return rider,[]
    def monitor_offers():
        nonlocal acceptance_attempts, accepted_responses
        def watch_rider(rider):
            nonlocal acceptance_attempts, accepted_responses
            while not monitor_stop.is_set() and (deadline[0] is None or time.time()<deadline[0]):
                try:
                    offers=request(base,'GET',f"/api/riders/{rider['id']}/offers",token=rider['token'])['offers']
                except Exception as exc:
                    with assignment_lock: network_errors.append(str(exc))
                    monitor_stop.wait(.5); continue
                candidates=[]
                with assignment_lock:
                    for offer in offers:
                        offers_seen.add(offer['offer_id'])
                        oid=offer['order_id']
                        if oid not in assigned and oid not in in_flight:
                            in_flight.add(oid); candidates.append(offer)
                for offer in candidates:
                    oid=offer['order_id']
                    if args.accept:
                        with assignment_lock: acceptance_attempts+=1
                        try:
                            req=urllib.request.Request(base+f"/api/riders/{rider['id']}/offers/{offer['offer_id']}/accept",data=b'{}',headers={'Content-Type':'application/json','Authorization':'Bearer '+rider['token']},method='POST')
                            with urllib.request.urlopen(req,timeout=45) as res: status=res.status; result=json.loads(res.read()); error=None
                        except urllib.error.HTTPError as exc:
                            try: result=json.loads(exc.read())
                            except Exception: result={}
                            status=exc.code; error=None
                        except Exception as exc:
                            status=0; result={}; error=str(exc)
                        with assignment_lock:
                            in_flight.discard(oid)
                            if status==200 and result.get('accepted'):
                                accepted_responses+=1; assigned[oid]=rider['id']
                                if len(assigned)>=args.orders: monitor_stop.set()
                            elif error:
                                network_errors.append(error)
                            else:
                                code=result.get('error',{}).get('code',str(status))
                                rejected[code]=rejected.get(code,0)+1
                    else:
                        with assignment_lock:
                            assigned.setdefault(oid,rider['id'])
                            in_flight.discard(oid)
                            if len(assigned)>=args.orders: monitor_stop.set()
                if monitor_stop.is_set(): break
                monitor_stop.wait(.5)
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(riders)) as pool:
            futures=[pool.submit(watch_rider,rider) for rider in riders]
            for future in concurrent.futures.as_completed(futures):
                try: future.result()
                except Exception as exc:
                    with assignment_lock: watcher_errors.append(repr(exc))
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
        deadline[0]=time.time()+120
        monitor.join(120)
        monitor_stop.set(); monitor.join(timeout=2)
    stop.set()
    join_deadline=time.time()+5
    for thread in move_threads:
        remaining=join_deadline-time.time()
        if remaining<=0: break
        thread.join(timeout=remaining)
    if ping_errors: network_errors.extend(ping_errors)
    if args.dispatch:
        if args.accept:
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(20,len(customers))) as pool:
                persisted=list(pool.map(lambda item: request(base,'GET',f"/api/orders/{item[0]}",token=item[1]),zip(order_ids,[c['token'] for c in customers])))
            rider_load={}
            for order in persisted:
                rider_id=order.get('rider_id')
                if rider_id: rider_load[rider_id]=rider_load.get(rider_id,0)+1
            unique_orders=len({order['id'] for order in persisted if order.get('rider_id')})
            max_load=max(rider_load.values(),default=0)
            persisted_count=sum(bool(o.get('rider_id')) for o in persisted)
            capacity_violations=sum(load>capacity for load in rider_load.values())
            duplicate_assignments=persisted_count-unique_orders
            print(f"Orders created: {len(order_ids)}; offer IDs observed: {len(offers_seen)}; acceptance requests attempted: {acceptance_attempts}; successful acceptance responses: {accepted_responses}; persisted rider assignments: {persisted_count}/{len(order_ids)}; unique assigned orders: {unique_orders}; duplicate assignments: {duplicate_assignments}; max rider load: {max_load}/{capacity}; capacity violations: {capacity_violations}; location pings succeeded: {ping_successes}; location ping errors: {len(ping_errors)}; rejected offers: {rejected}; network errors: {len(network_errors)}; network error samples: {network_errors[:5]}; watcher errors: {watcher_errors[:5]}; elapsed: {time.time()-started:.1f}s")
            if persisted_count!=len(order_ids) or unique_orders!=len(order_ids) or duplicate_assignments or capacity_violations: raise SystemExit('Not every order has one persisted rider assignment within rider capacity')
        else:
            print(f"Offers assigned: {len(assigned)}/{len(order_ids)}; riders: {len(riders)}; location pings succeeded: {ping_successes}; location ping errors: {len(ping_errors)}; duplicate order offers: {len(order_ids)-len(assigned)}; elapsed: {time.time()-started:.1f}s")
            if len(assigned)!=len(order_ids): raise SystemExit('Not every order received a dispatch offer within 120 seconds')
    else: print(f"Orders created: {len(order_ids)}; riders moving: {len(riders)}; location pings succeeded: {ping_successes}; location ping errors: {len(ping_errors)}; elapsed: {time.time()-started:.1f}s")

if __name__=='__main__': main()
