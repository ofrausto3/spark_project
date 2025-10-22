import json, os, time, random, datetime as dt

root = "/notebooks/stream/input/orders"
os.makedirs(root, exist_ok=True)

order_id = 1
print("File emitter started — generating data continuously")

# Infinite loop for continuous streaming
while True:
    batch = []
    for _ in range(20):  # ~20 events per file
        evt = {
            "order_id": order_id,
            "customer_id": random.randint(1, 20000),
            "product_id": random.randint(1, 5000),
            "quantity": random.randint(1, 5),
            "total_amount": round(random.random() * 100 + 5, 2),
            "event_time": dt.datetime.utcnow().isoformat(timespec="seconds")
        }
        batch.append(evt)
        order_id += 1

    fname = os.path.join(root, f"orders_{int(time.time())}.json")
    with open(fname, "w") as f:
        for r in batch:
            f.write(json.dumps(r) + "\n")

    time.sleep(2)
