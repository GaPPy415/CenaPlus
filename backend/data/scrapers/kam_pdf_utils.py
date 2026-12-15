"""PDF table extraction for KAM market price lists."""

import re
import time

NAME_KEYWORDS = ("назив", "стока", "производ")
PRICE_KEYWORDS = ("продажна", "продажна цена", "цена")
REGULAR_PRICE_KEYWORDS = ("редовна цена", "редовна")
DISCOUNT_PRICE_KEYWORDS = ("цена со попуст",)
DESC_KEYWORDS = ("опис", "опис на стока")
SINGULAR_KEYWORDS = ("единечна", "единечна цена", "единична", "единична цена")


def _col_index_from_headers(
    headers: list[str], keywords: tuple[str, ...]
) -> int | None:
    hdrs = [str(h).strip().lower() for h in headers]
    for i, h in enumerate(hdrs):
        if any(kw in h for kw in keywords):
            return i
    for i, h in enumerate(hdrs):
        if any(tok in h for kw in keywords for tok in kw.split()):
            return i
    return None


def _clean_price(s: str) -> int | None:
    if not s:
        return None
    if m := re.search(r"(\d{1,6})(?:\s*ден\.?)?", str(s)):
        return int(m.group(1))
    m = re.search(r"(\d+[.,]\d+)", str(s))
    return int(float(m.group(1).replace(",", "."))) if m else None


def _extract_table_rows(headers: list[str], rows) -> list[dict]:
    name_col = _col_index_from_headers(headers, NAME_KEYWORDS)
    price_col = _col_index_from_headers(headers, PRICE_KEYWORDS)
    reg_col = _col_index_from_headers(headers, REGULAR_PRICE_KEYWORDS)
    disc_col = _col_index_from_headers(headers, DISCOUNT_PRICE_KEYWORDS)
    desc_col = _col_index_from_headers(headers, DESC_KEYWORDS)
    sing_col = _col_index_from_headers(headers, SINGULAR_KEYWORDS)
    results: list[dict] = []
    for row in rows:
        try:
            cell = lambda idx: row[idx] if idx is not None and idx < len(row) else None
            raw_name = cell(name_col)
            name = (
                str(raw_name).replace("\n", " ").strip()
                if raw_name is not None
                else None
            )
            price = _clean_price(cell(price_col))
            regular_price = _clean_price(cell(reg_col))
            discount_price = _clean_price(cell(disc_col))
            if (
                price is not None
                and discount_price is not None
                and 0 < discount_price < price
            ):
                regular_price = regular_price if regular_price is not None else price
                price = discount_price
            raw_desc = cell(desc_col)
            raw_sing = cell(sing_col)
            description = (
                str(raw_desc).replace("\n", " ").strip() if raw_desc is not None else ""
            )
            singular_price = (
                str(raw_sing).replace("\n", " ").strip()
                if raw_sing not in (None, "")
                else None
            )
        except Exception:
            continue
        if name and price is not None:
            results.append(
                {
                    "name": f"{name} - {description}" if description else name,
                    "price": price,
                    "singular_price": singular_price,
                    "regular_price": regular_price,
                }
            )
    return results


def extract_name_price_with_camelot(pdf_path: str) -> list[dict]:
    try:
        import camelot
    except Exception:
        return []
    results: list[dict] = []
    for flavor in ("lattice", "stream"):
        try:
            tables = camelot.read_pdf(pdf_path, pages="all", flavor=flavor)
        except Exception:
            tables = []
        for t in tables:
            df = t.df.copy()
            if df.empty:
                continue
            headers = df.iloc[0].tolist()
            has_hdr = (
                _col_index_from_headers(headers, NAME_KEYWORDS) is not None
                and _col_index_from_headers(headers, PRICE_KEYWORDS) is not None
            )
            results.extend(
                _extract_table_rows(
                    headers,
                    [
                        r.tolist()
                        for _, r in (df.iloc[1:] if has_hdr else df).iterrows()
                    ],
                )
            )
        if results:
            return results
    return results


def extract_name_price_with_pdfplumber(pdf_path: str) -> list[dict]:
    try:
        import pdfplumber
    except Exception:
        return []
    results: list[dict] = []
    with pdfplumber.open(pdf_path) as pdf:
        for page in pdf.pages:
            try:
                tables = page.extract_tables()
            except Exception:
                tables = []
            for table in tables:
                if not table or not any(table):
                    continue
                headers = [str(x or "").strip() for x in table[0]]
                has_hdr = (
                    _col_index_from_headers(headers, NAME_KEYWORDS) is not None
                    and _col_index_from_headers(headers, PRICE_KEYWORDS) is not None
                )
                results.extend(
                    _extract_table_rows(headers, table[1 if has_hdr else 0 :])
                )
    return results


def extract_name_price(pdf_path: str) -> dict:
    start = time.time()
    rows = extract_name_price_with_camelot(
        pdf_path
    ) or extract_name_price_with_pdfplumber(pdf_path)
    result = {
        row["name"]: [row["price"], row["singular_price"], row.get("regular_price")]
        for row in rows
    }
    print(
        f"Extracted {len(result)} products from {pdf_path} in {round(time.time() - start, 2)}s"
    )
    return result
