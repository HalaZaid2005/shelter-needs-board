import json, time, urllib.error, urllib.request, uuid

GATEWAY = "http://localhost:8000"
TOXIPROXY = "http://localhost:8474"

def req(method, url, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    r = urllib.request.Request(url, data=data, headers=hdrs, method=method)
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(r, timeout=15) as resp:
            return resp.status, (time.perf_counter() - t0) * 1000
    except urllib.error.HTTPError as e:
        return e.code, (time.perf_counter() - t0) * 1000

def pct(vals, p):
    s = sorted(vals)
    return round(s[min(int(len(s) * p), len(s) - 1)], 2)

def bench(label, n=30):
    times, codes = [], {}
    for i in range(n):
        st, ms = req("POST", f"{GATEWAY}/needs",
                     {"shelter_id": f"Shelter-{(i%5)+1}", "category": "water", "quantity": 100},
                     {"Idempotency-Key": f"b-{uuid.uuid4().hex[:10]}"})
        times.append(ms)
        codes[st] = codes.get(st, 0) + 1
    print(f"[{label}] n={n} | statuses={codes} | p50={pct(times,0.5)} ms | p95={pct(times,0.95)} ms")

def set_delay(ms):
    req("POST", f"{TOXIPROXY}/proxies/needs_board_proxy/toxics",
        {"name": "latency_toxic", "type": "latency", "stream": "downstream",
         "toxicity": 1.0, "attributes": {"latency": ms}})

def clear_delay():
    req("DELETE", f"{TOXIPROXY}/proxies/needs_board_proxy/toxics/latency_toxic")

if __name__ == "__main__":
    req("POST", f"{GATEWAY}/subscriptions", {"org_id": "Org-Alpha", "category": "water"})
    clear_delay()
    bench("1. Normal Load", n=30)
    set_delay(300)
    bench("2. Toxiproxy +300ms", n=20)
    clear_delay()
    set_delay(2500)
    bench("3. Toxiproxy +2500ms", n=5)
    clear_delay()