import json
from datetime import datetime, timezone
from random import Random
from time import sleep
from uuid import uuid4

from config.database import connect
from config.settings import directory


def simulate(count=25, interval=1.0, stop=None, seed=None):
    if count < 1 or interval < 0:
        raise ValueError("Nombre de fichiers positif et intervalle non négatif requis.")
    with connect() as db:
        clients = db.rows("SELECT customer_id,country FROM customers ORDER BY customer_id LIMIT 1000")
        products = db.rows("SELECT product_id,current_price FROM products ORDER BY product_id LIMIT 1000")
    if not clients or not products:
        raise ValueError("Importez un historique contenant des produits et des clients.")
    random = Random(seed)
    folder = directory("bronze", "stream")
    published = 0
    for index in range(count):
        if stop and stop.is_set():
            break
        product, client = random.choice(products), random.choice(clients)
        event_id = uuid4().hex
        status = random.choices(("completed", "returned", "cancelled"), weights=(90, 6, 4))[0]
        data = dict(event_id=event_id, event_time=datetime.now(timezone.utc).isoformat(),
                    quantity=random.randint(1, 5), unit_price=float(product["current_price"]), status=status,
                    product_id=product["product_id"], **client)
        staging = folder / f".{event_id}.tmp"
        staging.write_text(json.dumps(data, ensure_ascii=False) + "\n", encoding="utf-8")
        staging.replace(folder / f"{event_id}.json")
        published += 1
        if index + 1 < count:
            if stop:
                stop.wait(interval)
            else:
                sleep(interval)
    return published
