#!/usr/bin/env python3
"""End-to-end check of the coffee shop (needs: docker compose --profile coffee up -d --build --wait).

Python standard library only. Exercises: the happy path across four services in three languages, a declined payment,
and a contract rejection at the edge.
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

BASE = os.environ.get("COFFEE_ORDER_SERVICE_URL", "http://localhost:5060")


def call(method, path, body=None):
    req = urllib.request.Request(BASE + path, method=method, data=json.dumps(body).encode() if body is not None else None,
                                 headers={"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def wait_for(order_id, statuses, timeout=60):
    end = time.time() + timeout
    while time.time() < end:
        _, order = call("GET", f"/orders/{order_id}")
        if order["status"] in statuses:
            return order
        time.sleep(0.5)
    raise AssertionError(f"order {order_id} never reached {statuses}; last: {json.dumps(order, indent=2)}")


def check(cond, message):
    print(("  ok   " if cond else "  FAIL ") + message)
    if not cond:
        sys.exit(1)


def main():
    print("1. happy path: two drinks, paid, brewed, delivered")
    status, placed = call("POST", "/orders", {"customerName": "Ada", "paymentToken": "tok_visa", "items": [
        {"drink": "latte", "size": "grande", "milk": "oat", "extraShots": 1},
        {"drink": "americano", "size": "tall", "milk": "none", "extraShots": 0}]})
    check(status == 202, f"order accepted (202) -> {status}")
    check(placed["total"] == 9.50, f"priced by the order service: {placed['total']}")
    order = wait_for(placed["orderId"], {"completed", "declined"})
    check(order["status"] == "completed", f"order completed: {order['status']}")
    events = [t["event"] for t in order["timeline"]]
    for name, n in [("order-placed", 1), ("payment-captured", 1), ("drink-requested", 2), ("drink-started", 2),
                    ("drink-ready", 2), ("drink-delivered", 2)]:
        check(events.count(name) == n, f"timeline has {n} x {name}")
    check(events[0] == "order-placed" and events[1] == "payment-captured", "payment follows the order, before any drink")
    check(events.index("drink-requested") < events.index("drink-started") < events.index("drink-ready") < events.index("drink-delivered"),
          "each stage follows the previous one")
    check(all(d["state"] == "delivered" for d in order["drinks"]), "every drink delivered")

    print("2. declined payment: no drinks are made")
    _, declined = call("POST", "/orders", {"customerName": "Bob", "paymentToken": "tok_declined", "items": [
        {"drink": "mocha", "size": "venti", "milk": "whole", "extraShots": 2}]})
    order = wait_for(declined["orderId"], {"declined", "completed"})
    check(order["status"] == "declined", "order declined")
    time.sleep(2)
    _, order = call("GET", f"/orders/{declined['orderId']}")
    check(not any(t["event"] == "drink-requested" for t in order["timeline"]), "no drink was requested")

    print("3. contract validation at the edge")
    status, body = call("POST", "/orders", {"customerName": "Eve", "paymentToken": "tok_visa", "items": [
        {"drink": "latte", "size": "gigantic", "milk": "oat", "extraShots": 0}]})
    check(status == 422, f"unknown size rejected (422) -> {status}")
    check(any(e["path"] == "$.items[0].size" for e in body["errors"]), f"error points at $.items[0].size: {body['errors']}")
    status, body = call("POST", "/orders", {"customerName": "Eve", "paymentToken": "tok_visa", "items": []})
    check(status == 422, f"empty order rejected (422) -> {status}")
    status, _ = call("GET", "/orders/00000000-0000-0000-0000-000000000000")
    check(status == 404, "unknown order is 404")
    print("PASS")


if __name__ == "__main__":
    main()
