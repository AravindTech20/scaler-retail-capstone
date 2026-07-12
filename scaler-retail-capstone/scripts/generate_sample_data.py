"""
Generates the 8 CSVs into ./data/ with the exact source schema, deliberately
seeded with the defects the pipeline is supposed to catch:

  * duplicate PKs                  (customers, orders, payments)
  * negative total_amount          (orders)
  * invalid order_status           (orders)
  * null / zero quantity           (order_items)
  * null product_id                (order_items)
  * negative quantity_available    (inventory)
  * unstandardised casing          ('ONLINE', ' upi ', 'warehouse')
  * mixed boolean encodings        (Y/N, 1/0, true/false)
  * padded whitespace + mixed-case emails
  * payment amount != order total
  * orphan FKs                     (order -> missing customer)
  * stale inventory snapshots

This exists so the repo is runnable end-to-end without the Google-Drive files.
"""
from __future__ import annotations

import csv
import os
import random
from datetime import date, datetime, timedelta

random.seed(42)
OUT = os.path.join(os.path.dirname(__file__), "..", "data")
os.makedirs(OUT, exist_ok=True)

N_CUST, N_STORE, N_PROD, N_ORDER, N_CLICK = 2000, 40, 300, 12000, 30000

CITIES = [("Bengaluru", "Karnataka", "South"), ("Mumbai", "Maharashtra", "West"),
          ("Delhi", "Delhi", "North"), ("Chennai", "Tamil Nadu", "South"),
          ("Kolkata", "West Bengal", "East"), ("Hyderabad", "Telangana", "South"),
          ("Pune", "Maharashtra", "West"), ("Jaipur", "Rajasthan", "North"),
          ("Lucknow", "Uttar Pradesh", "North"), ("Bhubaneswar", "Odisha", "East")]

CATS = {
    "Electronics": (["Mobile", "Laptop", "Audio", "TV"], 5000, 150000),
    "Fashion":     (["Menswear", "Womenswear", "Footwear"], 400, 12000),
    "Grocery":     (["Staples", "Beverages", "Snacks"], 30, 1200),
    "Home":        (["Kitchen", "Furniture", "Decor"], 200, 40000),
}
BRANDS = ["Acme", "Zenith", "Nova", "Orbit", "Kite", "Lumen", "Vertex"]
START, END = date(2024, 1, 1), date(2025, 12, 31)


def rd(a=START, b=END):
    return a + timedelta(days=random.randint(0, (b - a).days))


def w(name, header, rows):
    p = os.path.join(OUT, name)
    with open(p, "w", newline="") as f:
        wr = csv.writer(f)
        wr.writerow(header)
        wr.writerows(rows)
    print(f"  {name:24s} {len(rows):>7,} rows")


# ---------------------------------------------------------------- customers
cust_rows, cust_ids = [], []
for i in range(N_CUST):
    cid = f"CUST{i+1:06d}"
    cust_ids.append(cid)
    city, state, _ = random.choice(CITIES)
    fn, ln = random.choice(["Arjun", "Priya", "Rahul", "Sneha", "Vikram", "Anita"]), \
             random.choice(["Sharma", "Iyer", "Nair", "Reddy", "Patel", "Gupta"])
    # DEFECT: padded whitespace, mixed-case email
    if i % 17 == 0:
        fn = f"  {fn}  "
    email = f"{fn.strip()}.{ln}{i}@Mail.COM" if i % 5 == 0 else f"{fn.strip().lower()}.{ln.lower()}{i}@mail.com"
    # DEFECT: some null phones, some malformed
    phone = "" if i % 23 == 0 else (f"+91-{random.randint(7000000000, 9999999999)}"
                                    if i % 3 else str(random.randint(7000000000, 9999999999)))
    ctype = random.choice(["Online", "Offline", "Both"])
    if i % 97 == 0:
        ctype = "UNKNOWN_TYPE"                      # DEFECT: invalid enum
    active = random.choice(["true", "false", "Y", "N", "1", "0"])   # DEFECT: mixed bool
    cust_rows.append([cid, fn, ln, email, phone, city, state,
                      rd().isoformat(), ctype, active])
# DEFECT: duplicate customer_id (50 dupes)
for r in random.sample(cust_rows, 50):
    d = list(r); d[7] = rd().isoformat()
    cust_rows.append(d)
random.shuffle(cust_rows)
w("customers.csv",
  ["customer_id", "first_name", "last_name", "email", "phone_number", "city",
   "state", "signup_date", "customer_type", "is_active"], cust_rows)

# ------------------------------------------------------------------- stores
store_rows, store_ids = [], []
for i in range(N_STORE):
    sid = f"STR{i+1:04d}"
    store_ids.append(sid)
    city, state, region = random.choice(CITIES)
    store_rows.append([sid, f"Scaler {city} #{i+1}", city, state,
                       region if i % 31 else region.upper(),   # DEFECT: casing
                       rd(date(2018, 1, 1), date(2024, 6, 1)).isoformat(),
                       random.choice(["Flagship", "Express", "Hypermarket"])])
w("stores.csv",
  ["store_id", "store_name", "city", "state", "region", "opening_date",
   "store_type"], store_rows)

# ----------------------------------------------------------------- products
prod_rows, prod_ids, prod_price = [], [], {}
i = 0
for cat, (subs, lo, hi) in CATS.items():
    for _ in range(N_PROD // len(CATS)):
        i += 1
        pid = f"PRD{i:06d}"
        prod_ids.append(pid)
        price = round(random.uniform(lo, hi), 2)
        prod_price[pid] = price
        cost = round(price * random.uniform(0.55, 0.85), 2)
        prod_rows.append([pid, f"{random.choice(BRANDS)} {random.choice(subs)} {i}",
                          cat if i % 29 else cat.lower(),    # DEFECT: casing
                          random.choice(subs), random.choice(BRANDS),
                          price, cost, rd(date(2022, 1, 1)).isoformat(),
                          random.choice(["true", "false", "Y", "1"])])
w("products.csv",
  ["product_id", "product_name", "category", "sub_category", "brand", "price",
   "cost_price", "launch_date", "is_active"], prod_rows)

# ---------------------------------------------------------------- inventory
inv_rows = []
for i, pid in enumerate(prod_ids * 3):
    loc_is_store = i % 2 == 0
    ltype = random.choice(["Store", "store", "STORE"]) if loc_is_store \
        else random.choice(["Warehouse", "warehouse"])       # DEFECT: casing
    lid = random.choice(store_ids) if loc_is_store else f"WH{random.randint(1,8):03d}"
    qty = random.randint(0, 500)
    if i % 211 == 0:
        qty = -random.randint(1, 20)                          # DEFECT: negative stock
    # DEFECT: some snapshots are stale (>90d old)
    ts = datetime.now() - timedelta(days=random.choice([1, 2, 5, 400]),
                                    hours=random.randint(0, 23))
    inv_rows.append([f"INV{i+1:07d}", pid, ltype, lid, qty,
                     random.randint(10, 50), ts.strftime("%Y-%m-%d %H:%M:%S")])
w("inventory.csv",
  ["inventory_id", "product_id", "location_type", "location_id",
   "quantity_available", "recorder_level", "last_updated"], inv_rows)

# ------------------------------------------- orders / order_items / payments
order_rows, item_rows, pay_rows = [], [], []
STATUSES = ["Placed", "Shipped", "Delivered", "Cancelled"]
METHODS = ["UPI", "Card", "NetBanking", "Cash"]
FAIL_REASONS = ["Insufficient Funds", "Bank Timeout", "Invalid CVV", "Gateway Error"]
item_seq = 0

for i in range(N_ORDER):
    oid = f"ORD{i+1:08d}"
    pid_pay = f"PAY{i+1:08d}"
    od = rd()
    ots = datetime.combine(od, datetime.min.time()) + timedelta(
        hours=random.randint(6, 23), minutes=random.randint(0, 59))
    channel = random.choice(["Online", "Store"])
    if i % 41 == 0:
        channel = channel.upper()                              # DEFECT: casing
    is_store = channel.lower() == "store"
    sid = random.choice(store_ids) if is_store else ""
    src = random.choice(["Web", "App", "POS"]) if not is_store else "POS"
    status = random.choices(STATUSES, weights=[15, 20, 55, 10])[0]
    if i % 401 == 0:
        status = "IN_TRANSIT"                                  # DEFECT: invalid enum

    # line items
    total = 0.0
    for _ in range(random.randint(1, 4)):
        item_seq += 1
        p = random.choice(prod_ids)
        q = random.randint(1, 5)
        ip = prod_price[p]
        disc = round(ip * q * random.choice([0, 0, 0, 0.05, 0.1, 0.2]), 2)
        lt = round(ip * q - disc, 2)
        total += lt
        if item_seq % 307 == 0:
            q = 0                                              # DEFECT: qty 0
        if item_seq % 401 == 0:
            p = ""                                             # DEFECT: null product
        item_rows.append([f"OI{item_seq:09d}", oid, p, q, ip, disc, lt])
    total = round(total, 2)
    if i % 503 == 0:
        total = -abs(total)                                    # DEFECT: negative total

    cid = random.choice(cust_ids)
    if i % 601 == 0:
        cid = "CUST999999"                                     # DEFECT: orphan FK

    order_rows.append([oid, cid, channel, sid, src, od.isoformat(),
                       ots.strftime("%Y-%m-%d %H:%M:%S"), status, total, pid_pay])

    # payment
    failed = random.random() < 0.08
    pstat = "Failed" if failed else "Success"
    method = random.choice(METHODS)
    if i % 53 == 0:
        method = f" {method.lower()} "                         # DEFECT: casing/pad
    amt = 0.0 if failed else total
    if i % 307 == 0 and not failed:
        amt = round(total + random.uniform(1, 50), 2)          # DEFECT: amount mismatch
    pay_rows.append([pid_pay, oid, method, pstat,
                     random.choice(FAIL_REASONS) if failed else "",
                     (ots + timedelta(minutes=random.randint(1, 20)))
                     .strftime("%Y-%m-%d %H:%M:%S"), amt])

# DEFECT: duplicate order_id and payment_id
for r in random.sample(order_rows, 60):
    order_rows.append(list(r))
for r in random.sample(pay_rows, 60):
    pay_rows.append(list(r))
random.shuffle(order_rows)

w("orders.csv",
  ["order_id", "customer_id", "order_channel", "store_id", "order_source",
   "order_date", "order_timestamp", "order_status", "total_amount",
   "payment_id"], order_rows)
w("order_items.csv",
  ["order_item_id", "order_id", "product_id", "quantity", "item_price",
   "discount_amount", "line_total"], item_rows)
w("payments.csv",
  ["payment_id", "order_id", "payment_method", "payment_status",
   "failure_reason", "payment_timestamp", "amount_paid"], pay_rows)

# ------------------------------------------------------------- clickstream
click_rows = []
EVENTS = ["view", "add_to_cart", "purchase", "search"]
for i in range(N_CLICK):
    ts = datetime.combine(rd(), datetime.min.time()) + timedelta(
        hours=random.randint(0, 23), minutes=random.randint(0, 59))
    city, _, _ = random.choice(CITIES)
    cid = random.choice(cust_ids) if random.random() > 0.25 else ""   # anonymous
    et = random.choices(EVENTS, weights=[55, 20, 8, 17])[0]
    if i % 997 == 0:
        et = "BOUNCE"                                          # DEFECT: invalid enum
    click_rows.append([
        f"EVT{i+1:09d}", cid, f"SES{random.randint(1, N_CLICK // 4):08d}", et,
        random.choice(prod_ids) if et != "search" else "",
        ts.strftime("%Y-%m-%d %H:%M:%S"),
        random.choice(["Mobile", "Desktop"]), city,
        f"/p/{random.choice(prod_ids).lower()}",
        random.choice(["google", "direct", "instagram", "email", ""]),
    ])
w("clickstream_logs.csv",
  ["event_id", "customer_id", "session_id", "event_type", "product_id",
   "event_timestamp", "device_type", "location_city", "page_url",
   "referrer_source"], click_rows)

print("\nSample data generated in ./data/")
