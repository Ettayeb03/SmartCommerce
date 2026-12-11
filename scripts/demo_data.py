import csv
from datetime import date, timedelta
from random import Random

from config.settings import directory

PRODUCTS = [
    ("P01", "Lampe de bureau", "Maison", 29.90),
    ("P02", "Tasse en grès", "Maison", 12.50),
    ("P03", "Boîte en bambou", "Maison", 16.90),
    ("P04", "Carnet A5", "Papeterie", 6.90),
    ("P05", "Stylo gel", "Papeterie", 3.90),
    ("P06", "Calendrier mural", "Papeterie", 11.90),
    ("P07", "Gourde inox", "Accessoires", 22.90),
    ("P08", "Sac en toile", "Accessoires", 15.90),
    ("P09", "Pochette zippée", "Accessoires", 9.90),
    ("P10", "Porte-cartes", "Accessoires", 14.90),
]


def demo_csv(days=135):
    target = directory("demo") / "smartcommerce-demo.csv"
    rand = Random(17)
    start = date(2025, 1, 1)
    with target.open("w", encoding="utf-8", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["order_id", "product_id", "product_name", "quantity", "order_date",
                         "unit_price", "customer_id", "country", "status", "category"])
        for offset in range(days):
            day = start + timedelta(days=offset)
            for index in range(6 + (day.weekday() >= 5) * 2):
                client = rand.choices(range(1, 46), weights=range(45, 0, -1))[0]
                country = ("Maroc", "France", "Belgique")[client % 3]
                status = rand.choices(("completed", "returned", "cancelled"), weights=(93, 4, 3))[0]
                sizes = rand.sample(PRODUCTS, k=rand.choice((1, 2, 2, 3)))
                for sku, label, category, price in sizes:
                    units = rand.randint(1, 4) * (-1 if status == "returned" else 1)
                    writer.writerow([f"DEMO-{offset:04d}-{index}", sku, label, units, f"{day} {9+index:02d}:00:00",
                                     price, f"D{client:03d}", country, status, category])
    return target
