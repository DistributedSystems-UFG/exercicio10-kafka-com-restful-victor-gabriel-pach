import requests
from datetime import datetime, timedelta
from const import SERVICE_HOST, SERVICE_PORT

BASE = f"http://{SERVICE_HOST}:{SERVICE_PORT}"

# Latest average
r = requests.get(f"{BASE}/latest")
print("Latest average:", r.json())

# Full history
r = requests.get(f"{BASE}/history")
records = r.json()
print(f"History ({len(records)} records):")
for rec in records:
    print(f"  {rec['timestamp']} → {rec['average']}°C")

# Average in last hour
now = datetime.utcnow()
one_hour_ago = now - timedelta(hours=1)
r = requests.get(f"{BASE}/range", params={
    "start": one_hour_ago.isoformat(),
    "end": now.isoformat()
})
print("Average in last hour:", r.json())