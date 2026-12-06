"""
Synthetic sample files for the app.

Writes a shop catalog and a supplier feed that share most products, with a
known share of missing products and price differences on each side. On
request also a warehouse stock count and a web shop listing of the same
products, to compare more than two files.
"""

import csv
import math
from pathlib import Path
from typing import Dict

from .sources import app_dir

BRANDS = ["Aldera", "Brontis", "Calyx", "Dorvik", "Elmar", "Fenwick", "Galdo", "Hestia", "Ionis", "Jurek"]
CATEGORIES = ["Audio", "Cables", "Storage", "Lighting", "Kitchen", "Garden", "Tools", "Office", "Toys", "Sport"]
NOUNS = ["Speaker", "Adapter", "Drive", "Lamp", "Kettle", "Hose", "Drill", "Stapler", "Puzzle", "Bottle"]
SUPPLIERS = ["Nordwind Trading", "Meridian Supply", "Kastro Wholesale"]

WAREHOUSES = ["Athens", "Patras", "Volos", "Heraklion"]

EAN_BASE = 5_200_000_000_000


def _coprime_step(n: int) -> int:
    step = int(n * 0.6180339887) | 1
    while math.gcd(step, n) != 1:
        step += 2
    return step


def generate_demo(rows: int, sorted_by_key: bool = False, files: int = 2) -> Dict[str, object]:
    """
    Write sample files with `rows` catalog products and return their paths.

    `files` is how many to write: 2 (catalog and supplier feed), 3 (plus the
    warehouse stock count) or 4 (plus the web shop listing).

    Of the catalog: 4% are missing from the feed and 3% have a different
    price there. The feed also carries 2% products the catalog does not have,
    and its rows are in a different order unless `sorted_by_key` is set, in
    which case both files are in key order (what a merge join needs).
    """
    rows = max(1000, int(rows))
    folder = app_dir("demo")
    catalog = folder / f"catalog_{rows}.csv"
    feed = folder / f"supplier_feed_{'sorted_' if sorted_by_key else ''}{rows}.csv"
    extra = rows // 50

    if not catalog.exists():
        with open(catalog, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["ean", "sku", "name", "brand", "category", "price", "stock"])
            for i in range(rows):
                w.writerow(_catalog_row(i))

    if not feed.exists():
        total = rows + extra
        step = _coprime_step(total)
        with open(feed, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow(["barcode", "title", "supplier_price", "qty", "supplier"])
            for n in range(total):
                i = n if sorted_by_key else (n * step + 7) % total
                if i < rows and i % 25 == 3:
                    continue  # catalog product the supplier does not list
                w.writerow(_feed_row(i))

    written = [{"name": "catalog", "path": str(catalog)}, {"name": "feed", "path": str(feed)}]
    note = ("Synthetic sample data: 4% of catalog products are missing from the feed, "
            "3% have a different price, and the feed has 2% extra products. "
            + ("Both files are sorted by the key, so merge join works."
               if sorted_by_key else "The feed is in a different order than the catalog."))

    if files >= 3:
        warehouse = folder / f"warehouse_stock_{rows}.csv"
        if not warehouse.exists():
            step = _coprime_step(rows)
            with open(warehouse, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["ean", "warehouse", "on_hand", "counted"])
                for n in range(rows):
                    i = (n * step + 11) % rows
                    if i % 20 == 7:
                        continue  # product that was never counted
                    w.writerow(_warehouse_row(i))
        written.append({"name": "warehouse", "path": str(warehouse)})
        note += " The warehouse count misses 5% of the products and disagrees with the catalog's stock on 6%."

    if files >= 4:
        webshop = folder / f"web_shop_{rows}.csv"
        if not webshop.exists():
            total = rows + rows // 100
            step = _coprime_step(total)
            with open(webshop, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f)
                w.writerow(["ean", "title", "web_price", "visible"])
                for n in range(total):
                    i = (n * step + 3) % total
                    if i < rows and i % 10 == 9:
                        continue  # product that is not on the web shop
                    w.writerow(_webshop_row(i))
        written.append({"name": "webshop", "path": str(webshop)})
        note += " The web shop lists 90% of the products, 2% of them at another price, plus 1% of its own."

    return {
        "a": str(catalog),
        "b": str(feed),
        "files": written,
        "rows": rows,
        "sorted": sorted_by_key,
        "note": note,
    }


def _warehouse_row(i: int):
    stock = i * 13 % 250
    if i % 17 == 4:
        stock += 3  # the count found more than the catalog says
    return [EAN_BASE + i, WAREHOUSES[i % 4], stock, f"2024-11-{1 + i % 28:02d}"]


def _webshop_row(i: int):
    price = _price(i)
    if i % 50 == 11:
        price = round(price * 0.95, 2)  # a web-only discount
    return [EAN_BASE + i, _name(i), f"{price:.2f}", "yes" if i % 40 else "no"]


def _price(i: int) -> float:
    return round(4.9 + (i * 37 % 19_900) / 100, 2)


def _name(i: int) -> str:
    return f"{BRANDS[i % 10]} {NOUNS[(i // 10) % 10]} {100 + i % 900}"


def _catalog_row(i: int):
    return [
        EAN_BASE + i,
        f"SKU-{i:08d}",
        _name(i),
        BRANDS[i % 10],
        CATEGORIES[(i // 7) % 10],
        f"{_price(i):.2f}",
        i * 13 % 250,
    ]


def _feed_row(i: int):
    price = _price(i)
    if i % 33 == 5:
        price = round(price * 1.08 + 0.5, 2)  # supplier changed the price
    return [
        EAN_BASE + i,
        _name(i),
        f"{price:.2f}",
        i * 29 % 400,
        SUPPLIERS[i % 3],
    ]
