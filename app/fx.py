import json
import logging
import os
import re
import xml.etree.ElementTree as ET
from dataclasses import asdict, dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from html.parser import HTMLParser
from pathlib import Path
from urllib.request import Request, urlopen

VN = timezone(timedelta(hours=7))
XML_URL = "https://portal.vietcombank.com.vn/Usercontrols/TVPortal.TyGia/pXML.aspx"
HTML_URL = "https://www.vietcombank.com.vn/en/personal/cong-cu-tien-ich/ty-gia"
LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class Rate:
    rate: str
    source: str
    retrieved_day: str
    published: str


def validated_rate(value):
    rate = Decimal(value.strip().replace(",", ""))
    if not rate.is_finite() or not Decimal(1000) < rate < Decimal(100000):
        raise ValueError("Invalid USD/VND rate")
    return str(rate)


def from_xml(body):
    root = ET.fromstring(body)
    usd = next(node for node in root.iter("Exrate") if node.get("CurrencyCode") == "USD")
    return validated_rate(usd.attrib["Transfer"]), (root.findtext("DateTime") or "").strip()


class RatePage(HTMLParser):
    def __init__(self):
        super().__init__()
        self.rows = []
        self.row = None
        self.cell = None
        self.text = []
        self.embedded_rate = None

    def handle_starttag(self, tag, attrs):
        if tag == "input":
            value = dict(attrs).get("value") or ""
            if value.startswith("{") and '"currencyCode"' in value:
                try:
                    state = json.loads(value)
                    usd = next(item for item in state["Data"] if item["currencyCode"] == "USD")
                    self.embedded_rate = validated_rate(usd["transfer"]), state.get("UpdatedDate", "")
                except (ValueError, KeyError, TypeError, StopIteration, ArithmeticError):
                    pass
        if tag == "tr":
            self.row = []
        elif tag in ("td", "th") and self.row is not None:
            self.cell = []
        elif tag == "img" and self.cell is not None and dict(attrs).get("alt"):
            self.cell.append(dict(attrs)["alt"])

    def handle_endtag(self, tag):
        if tag in ("td", "th") and self.cell is not None:
            self.row.append(" ".join(self.cell))
            self.cell = None
        elif tag == "tr" and self.row is not None:
            self.rows.append(self.row)
            self.row = None

    def handle_data(self, data):
        if data.strip():
            self.text.append(data.strip())
            if self.cell is not None:
                self.cell.append(data.strip())


def from_html(body):
    page = RatePage()
    page.feed(body.decode("utf-8-sig"))
    if page.embedded_rate:
        return page.embedded_rate
    for row in page.rows:
        if len(row) >= 5 and re.search(r"\bUSD\b", row[0], re.I):
            published = re.search(r"\d{1,2}:\d{2}\s+on\s+\d{1,2}/\d{1,2}/\d{4}",
                                  " ".join(page.text))
            return validated_rate(row[3]), published.group() if published else ""
    raise ValueError("USD transfer rate not present in Vietcombank exchange-rate HTML")


def download(url):
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 (HD10 POS coursework)"})
    with urlopen(request, timeout=12) as response:
        return response.read(8_000_000)


def verified(quote, day):
    validated_rate(quote.rate)
    if quote.retrieved_day != day or quote.source not in ("vcb_xml","vcb_html"):
        raise ValueError("Unexpected FX day or source")
    for fmt in ("%m/%d/%Y %I:%M:%S %p", "%H:%M on %d/%m/%Y", "%Y-%m-%dT%H:%M:%S%z",
                "%Y-%m-%dT%H:%M:%S.%f%z", "%Y-%m-%dT%H:%M:%S"):
        try:
            stamp = datetime.strptime(quote.published, fmt)
            break
        except ValueError:
            continue
    else:
        raise ValueError("Unrecognized publication timestamp")
    if stamp.tzinfo:
        stamp = stamp.astimezone(VN)
    age = (date.fromisoformat(day)-stamp.date()).days
    if not 0 <= age <= int(os.getenv("FX_MAX_AGE_DAYS","3")):
        raise ValueError("Stale or future quote")
    return quote


def lookup(cache, day):
    fixture = os.getenv("FX_DEMO_RATE")
    if fixture:
        return Rate(validated_rate(fixture), "demo", day, "")
    return verified(Rate(**json.loads((cache / f"{day}.json").read_text())), day)


def daily_rate(cache: Path, *, today: date | None = None, fetch=download):
    day = (today or datetime.now(VN).date()).isoformat()
    fixture = os.getenv("FX_DEMO_RATE")
    if fixture:
        return Rate(validated_rate(fixture), "demo", day, "")

    file = cache / f"{day}.json"
    if file.exists():
        return lookup(cache,day)
    for source, url, parser in (
        ("vcb_xml", os.getenv("FX_XML_URL", XML_URL), from_xml),
        ("vcb_html", os.getenv("FX_HTML_URL", HTML_URL), from_html),
    ):
        try:
            value, published = parser(fetch(url))
            verified(Rate(value, source, day, published),day)
        except Exception as error:
            LOG.warning("%s failed: %s", source, error)
            continue
        result = Rate(value, source, day, published)
        cache.mkdir(parents=True, exist_ok=True)
        temporary = file.with_suffix(".tmp")
        temporary.write_text(json.dumps(asdict(result)), encoding="utf-8")
        temporary.replace(file)
        return result
    raise RuntimeError(f"Both Vietcombank sources unavailable for {day}")
