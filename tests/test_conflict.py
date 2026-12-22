import json
import threading
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor

GATEWAY = "http://localhost:8000"

def req(method, url, body, headers=None):
    hdrs = {"Content-Type": "application/json"}
    if headers:
        hdrs.update(headers)
    r = urllib.request.Request(url, data=json.dumps(body).encode(), headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(r, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())

# 1. Create a need
_, created = req("POST", f"{GATEWAY}/needs",
            {"shelter_id": "Shelter-02", "category": "food", "quantity": 50},
            {"Idempotency-Key": f"conf-{uuid.uuid4().hex[:8]}"})
need_id = created["id"]
print(f"Created Need #{need_id}")

# 2. Two organizations claim at the exact same moment
barrier = threading.Barrier(2)
def claim(org):
    barrier.wait()
    st, res = req("POST", f"{GATEWAY}/needs/{need_id}/claim", {"org_id": org})
    return org, st, res

with ThreadPoolExecutor(max_workers=2) as ex:
    for org, st, res in ex.map(claim, ["Org-Alpha", "Org-Beta"]):
        print(f"{org} -> HTTP {st}: {res}")