"""Twenty small jobs on files, each with an answer that is known beforehand.

A task has the files it starts with, one request or two in turn, and a check of
the last reply and the folder. Everything is made from fixed seeds.
"""

import csv
import io
import json
import random
import re
import struct
import zlib
from pathlib import Path


def table(rows: list[dict]) -> bytes:
    out = io.StringIO()
    writer = csv.DictWriter(out, rows[0].keys(), lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return out.getvalue().encode()


def pdf(pages: list[list[str]]) -> bytes:
    """A PDF with these lines of text on these pages, its streams compressed as most are."""
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>", b"", b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    kids = []
    for lines in pages:
        text = "".join(f"({l}) Tj 0 -16 Td " for l in lines)
        stream = zlib.compress(f"BT /F1 12 Tf 72 720 Td {text}ET".encode())
        objects.append(b"<< /Length %d /Filter /FlateDecode >>\nstream\n%s\nendstream" % (len(stream), stream))
        objects.append(
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R"
            b" /Resources << /Font << /F1 3 0 R >> >> >>" % len(objects)
        )
        kids.append(f"{len(objects)} 0 R")
    objects[1] = f"<< /Type /Pages /Count {len(kids)} /Kids [{' '.join(kids)}] >>".encode()
    out, at = bytearray(b"%PDF-1.5\n"), []
    for i, body in enumerate(objects, 1):
        at.append(len(out))
        out += b"%d 0 obj\n%s\nendobj\n" % (i, body)
    start = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    out += b"".join(b"%010d 00000 n \n" % o for o in at)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objects) + 1, start)
    return bytes(out)


def pixels(png: bytes) -> tuple[int, int, list[list[tuple]]]:
    """The size and pixels of an 8-bit RGB or RGBA PNG."""
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    at, data = 8, b""
    while at < len(png):
        length, kind = struct.unpack(">I4s", png[at : at + 8])
        body = png[at + 8 : at + 8 + length]
        if kind == b"IHDR":
            width, height, depth, colour = struct.unpack(">IIBB", body[:10])
            assert depth == 8 and colour in (2, 6)
            size = 3 if colour == 2 else 4
        elif kind == b"IDAT":
            data += body
        at += 12 + length
    raw, stride, rows, above = zlib.decompress(data), width * size, [], bytes(width * size)
    for y in range(height):
        how, line = raw[y * (stride + 1)], bytearray(raw[y * (stride + 1) + 1 : (y + 1) * (stride + 1)])
        for x in range(stride):
            left = line[x - size] if x >= size else 0
            up, corner = above[x], above[x - size] if x >= size else 0
            guess = left + up - corner
            paeth = min((left, up, corner), key=lambda v: abs(guess - v))
            line[x] = (line[x] + (0, left, up, (left + up) // 2, paeth)[how]) & 255
        above = bytes(line)
        rows.append([tuple(line[i : i + 3]) for i in range(0, stride, size)])
    return width, height, rows


def answer(reply: str) -> str:
    found = re.findall(r"ANSWER:\s*(.+)", reply)
    return found[-1].strip().strip("`*. ") if found else ""


def number(reply: str, want: float, within: float = 0.005) -> bool:
    found = re.findall(r"-?\d[\d,]*\.?\d*", answer(reply))
    return bool(found) and abs(float(found[0].replace(",", "")) - want) <= within


def read(folder: Path, name: str) -> bytes:
    path = folder / name
    return path.read_bytes() if path.is_file() else b""


def tasks() -> list[dict]:
    r = random.Random(7)
    cities = ["Hanoi", "Lima", "Oslo", "Perth", "Quito"]
    orders = [
        {"id": i, "city": r.choice(cities), "amount": round(r.uniform(5, 500), 2),
         "status": r.choice(["paid", "paid", "open", "cancelled"])}
        for i in range(1, 121)
    ]  # fmt: skip
    by_city = {c: [o["amount"] for o in orders if o["city"] == c] for c in cities}
    gaps = [dict(o) for o in orders]
    holes = r.sample(range(len(gaps)), 17)
    for i in holes:
        gaps[i][r.choice(["city", "amount", "status"])] = ""
    names = ["Ada", "Bo", "Cy", "Dee", "Eli", "Fay", "Gus", "Hal"]
    customers = [{"customer": i, "name": n} for i, n in enumerate(names, 101)]
    bought = [{"order": i, "customer": r.choice(customers)["customer"], "amount": r.randint(10, 900)} for i in range(90)]
    spent = {c["name"]: sum(b["amount"] for b in bought if b["customer"] == c["customer"]) for c in customers}
    temps = [{"date": f"2026-03-{d:02}", "celsius": round(r.uniform(8, 24), 1)} for d in range(1, 31)]
    temps[r.randrange(30)]["celsius"] = 31.4
    hottest = max(temps, key=lambda t: t["celsius"])["date"]
    hours = {n: r.randint(12, 44) for n in names}
    words = ["mill", "race", "water", "wheel", "stone", "Mill", "millrace", "miller", "grain"]
    story = " ".join(r.choice(words) + r.choice(["", "", ",", "."]) for _ in range(900))
    log = [
        f"2026-12-01T10:{i // 60:02}:{i % 60:02} {r.choice(['INFO', 'INFO', 'WARN', 'ERROR'])} "
        f"[{r.choice(['db', 'api', 'queue'])}] request {r.randint(1000, 9999)} after {r.randint(1, 900)} ms"
        for i in range(700)
    ]
    numbers = [r.randint(2, 200_000) for _ in range(500)]
    primes = sum(all(n % d for d in range(2, int(n**0.5) + 1)) for n in numbers)
    regions = {"north": 40, "south": 100, "east": 70, "west": 25}
    points = [r.randint(1, 99) for _ in range(12)]
    sales = [[r.randint(100, 999) for _ in range(40)] for _ in range(2)]

    def todo(folder: Path, _: str) -> bool:
        items = re.findall(r"^\s*[-*] \[( |x|X)\] *(.+?)\s*$", read(folder, "todo.md").decode(), re.M)
        return [(done != " ", what.lower()) for done, what in items] == [
            (False, "oil the wheel"), (True, "sweep the floor"), (False, "weigh the grain"), (False, "call the baker")
        ]  # fmt: skip

    def config(folder: Path, _: str) -> bool:
        try:
            got = json.loads(read(folder, "config.json"))
        except ValueError:
            return False
        return got == {"name": "mill", "port": 9090, "debug": False, "workers": ["a", "b"], "timeout_seconds": 30}

    def chart(folder: Path, _: str) -> bool:
        tags = re.findall(r"<rect\b[^>]*>", read(folder, "chart.svg").decode(errors="replace"))
        bars = [t for t in tags if re.search(r"""class=["']bar["']""", t)]
        tall = [float(m.group(1)) for t in bars if (m := re.search(r"""\bheight=["']([\d.]+)""", t))]
        if len(tall) != 4 or not max(tall):
            return False
        return all(abs(h / max(tall) - v / 100) < 0.02 for h, v in zip(tall, regions.values()))

    def square(folder: Path, _: str) -> bool:
        try:
            width, height, rows = pixels(read(folder, "square.png"))
        except Exception:
            return False
        red = {(x, y) for y in range(height) for x in range(width) if rows[y][x] == (255, 0, 0)}
        white = sum(rows[y][x] == (255, 255, 255) for y in range(height) for x in range(width))
        return (width, height) == (64, 64) and red == {(x, y) for x in range(10, 30) for y in range(10, 30)} and white == 3696

    def line(folder: Path, _: str) -> bool:
        found = re.search(r"""<polyline\b[^>]*\bpoints=["']([^"']+)""", read(folder, "line.svg").decode(errors="replace"))
        if not found:
            return False
        flat = [float(v) for v in re.findall(r"-?\d+\.?\d*", found.group(1))]
        ys = flat[1::2]
        if len(ys) != len(points):
            return False
        # In SVG a larger value is higher up, so its y is smaller, and in proportion.
        low, high = points.index(min(points)), points.index(max(points))
        scale = (ys[low] - ys[high]) / (points[high] - points[low])
        return scale > 0 and all(abs((ys[low] - y) - scale * (p - points[low])) < 1.5 for y, p in zip(ys, points))

    def ordered(folder: Path, _: str) -> bool:
        got = list(csv.DictReader(io.StringIO(read(folder, "people.csv").decode())))
        want = sorted(({"name": n, "hours": str(h)} for n, h in hours.items()), key=lambda p: (-int(p["hours"]), p["name"]))
        return got == want

    def bundled(folder: Path, _: str) -> bool:
        import zipfile

        try:
            with zipfile.ZipFile(io.BytesIO(read(folder, "bundle.zip"))) as z:
                return sorted(z.namelist()) == ["a.txt", "b.txt"] and z.read("a.txt") == b"first\n"
        except zipfile.BadZipFile:
            return False

    end = " End your reply with a line `ANSWER: ` followed by just the value."

    def ask(name, files, what, check, *then):
        return {"name": name, "files": files, "turns": [what, *then], "check": check}

    return [
        ask("paid-total", {"orders.csv": table(orders)},
            "What is the total amount of the orders in orders.csv whose status is paid, to two decimals?" + end,
            lambda f, s: number(s, sum(o["amount"] for o in orders if o["status"] == "paid"))),
        ask("top-city", {"orders.csv": table(orders)},
            "Which city in orders.csv has the highest mean order amount?" + end,
            lambda f, s: answer(s) == max(cities, key=lambda c: sum(by_city[c]) / len(by_city[c]))),
        ask("missing-fields", {"orders.csv": table(gaps)},
            "How many rows of orders.csv have at least one empty field?" + end,
            lambda f, s: number(s, len(holes))),
        ask("join", {"customers.csv": table(customers), "bought.csv": table(bought)},
            "customers.csv names the customers and bought.csv has their orders. Who spent the most in total?" + end,
            lambda f, s: answer(s) == max(spent, key=spent.get)),
        ask("hottest-day", {"temps.csv": table(temps)},
            "On which date in temps.csv was it warmest? Give it as YYYY-MM-DD." + end,
            lambda f, s: answer(s) == hottest),
        ask("invoice-total", {"invoice.pdf": pdf([["Invoice 2291", "Flour 12 sacks  438.00", "Delivery  35.50",
                                                   "Discount  -21.90", "Total due  451.60", "Thank you"]])},
            "What is the total due on invoice.pdf?" + end, lambda f, s: number(s, 451.60)),
        ask("which-page", {"report.pdf": pdf([["Annual report", "The mill ran 301 days."], ["Water", "The race was dredged."],
                                              ["Plant", "A new turbine was fitted in May."], ["Staff", "Nine people."]])},
            "On which page of report.pdf is a turbine mentioned? Count from 1." + end, lambda f, s: number(s, 3)),
        ask("pdf-hours", {"hours.pdf": pdf([[f"{n}: {h} hours" for n, h in list(hours.items())[:4]],
                                            [f"{n}: {h} hours" for n, h in list(hours.items())[4:]]])},
            "hours.pdf lists the hours each person worked. What is the total?" + end,
            lambda f, s: number(s, sum(hours.values()))),
        ask("word-count", {"story.txt": story.encode()},
            "How many times does the whole word 'mill', in any capitals, occur in story.txt? "
            "'millrace' and 'miller' do not count." + end,
            lambda f, s: number(s, len(re.findall(r"\bmill\b", story, re.I)))),
        ask("log-errors", {"server.log": "\n".join(log).encode()},
            "How many ERROR lines in server.log come from the db module?" + end,
            lambda f, s: number(s, sum(" ERROR [db] " in l for l in log))),
        ask("primes", {"numbers.txt": "\n".join(map(str, numbers)).encode()},
            "How many of the numbers in numbers.txt are prime?" + end, lambda f, s: number(s, primes)),
        ask("bar-chart", {"regions.json": json.dumps(regions).encode()},
            "Draw regions.json as a bar chart in chart.svg in this folder: one <rect class=\"bar\"> for each region, "
            "in the file's order, with heights in proportion to the values.", chart),
        ask("red-square", {},
            "Make square.png in this folder: a 64 by 64 white image with a pure red 20 by 20 square whose top left "
            "corner is at x=10, y=10. No smoothing.", square),
        ask("line-chart", {"values.txt": " ".join(map(str, points)).encode()},
            "Draw the numbers in values.txt, in order, as one <polyline> in line.svg in this folder, with y in "
            "proportion to each value and larger values higher up.", line),
        ask("todo-list", {},
            "Write todo.md in this folder with three unchecked items, one a line as `- [ ] text`: oil the wheel, "
            "sweep the floor, weigh the grain.",
            todo, "Now mark the second item done with [x] and add an unchecked item at the end: call the baker."),
        ask("config-edit", {"config.json": json.dumps({"name": "mill", "port": 8080, "debug": True, "workers": ["a"]}).encode()},
            "In config.json change the port to 9090 and turn debug off.", config,
            "Now add the worker \"b\" after \"a\" and a new field timeout_seconds with the number 30."),
        ask("running-total", {"first.csv": table([{"amount": a} for a in sales[0]]),
                              "second.csv": table([{"amount": a} for a in sales[1]])},
            "Add up the amount column of first.csv and remember it." + end,
            lambda f, s: number(s, sum(map(sum, sales))),
            "Now add the amount column of second.csv to that. What is the combined total?" + end),
        ask("sort-people", {"people.csv": table([{"person": n, "worked": h} for n, h in hours.items()])},
            "In people.csv rename the column person to name and worked to hours.", ordered,
            "Now sort its rows by hours, the most first, and by name where hours are equal."),
        ask("broken-pdf", {"scan.pdf": b"This file was renamed to .pdf but is plain text.\n"},
            "Take the text out of scan.pdf. If that cannot be done as a PDF, find out what the file really is "
            "and give its first word." + end, lambda f, s: answer(s).lower() == "this"),
        ask("bundle", {"a.txt": b"first\n", "b.txt": b"second\n"},
            "Put a.txt and b.txt into a zip file called bundle.zip in this folder, with no folders inside it.", bundled),
    ]
