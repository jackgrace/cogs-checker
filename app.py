"""
COGS Checker Bot
Compares Shopify variant costs against supplier invoice prices.
Triggered via Slack slash command /cogs-check.
"""

import os
import json
import logging
import threading
from datetime import datetime, timedelta

import requests
from flask import Flask, request, jsonify

app = Flask(__name__)
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger(__name__)

PRICE_LIST_PATH = os.environ.get("PRICE_LIST_PATH", "supplier_prices.json")
with open(PRICE_LIST_PATH) as f:
    SUPPLIER_DATA = json.load(f)
SUPPLIER_PRICES = SUPPLIER_DATA["prices"]

SHOPIFY_API_VERSION = os.environ.get("SHOPIFY_API_VERSION", "2025-04")
TOLERANCE_USD = float(os.environ.get("COGS_TOLERANCE_USD", "0.10"))
TOLERANCE_PCT = float(os.environ.get("COGS_TOLERANCE_PCT", "3.0"))

_fx_cache = {"rates": {}, "fetched_at": None, "source": None}
FX_CACHE_TTL = timedelta(hours=6)


STORE_CONFIG = {
    "au": {"domain": "us-domainholdings.myshopify.com", "currency": "AUD", "token_env": "SHOPIFY_TOKEN_AU"},
    "uk": {"domain": "uk-domainholdings.myshopify.com", "currency": "GBP", "token_env": "SHOPIFY_TOKEN_UK"},
    "us": {"domain": "domainholdings.myshopify.com", "currency": "USD", "token_env": "SHOPIFY_TOKEN_US"},
    "ca": {"domain": "lux-iplpro.myshopify.com", "currency": "CAD", "token_env": "SHOPIFY_TOKEN_CA"},
    "eu": {"domain": "lux-skin-europe.myshopify.com", "currency": "EUR", "token_env": "SHOPIFY_TOKEN_EU"},
    "uae": {"domain": "lux-skin-uae.myshopify.com", "currency": "AED", "token_env": "SHOPIFY_TOKEN_UAE"},
}

_oauth_tokens = {}


def get_oauth_token(domain: str, client_id: str, client_secret: str) -> str:
    cache = _oauth_tokens.get(domain)
    if cache and cache["expires_at"] > datetime.utcnow():
        return cache["token"]
    try:
        resp = requests.post(
            f"https://{domain}/admin/oauth/access_token",
            json={"client_id": client_id, "client_secret": client_secret, "grant_type": "client_credentials"},
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()
        token = data["access_token"]
        expires_in = data.get("expires_in", 86399)
        _oauth_tokens[domain] = {
            "token": token,
            "expires_at": datetime.utcnow() + timedelta(seconds=expires_in - 300),
        }
        log.info(f"OAuth token refreshed for {domain} (expires in {expires_in}s)")
        return token
    except Exception as e:
        log.error(f"OAuth token fetch failed for {domain}: {e}")
        if cache:
            return cache["token"]
        return ""


def get_stores() -> dict:
    stores = {}
    for market, cfg in STORE_CONFIG.items():
        if cfg.get("oauth"):
            client_id = os.environ.get(cfg["client_id_env"], "")
            client_secret = os.environ.get(cfg["client_secret_env"], "")
            if client_id and client_secret:
                token = get_oauth_token(cfg["domain"], client_id, client_secret)
                if token:
                    stores[market] = {
                        "domain": cfg["domain"],
                        "token": token,
                        "currency": cfg["currency"],
                    }
        else:
            token = os.environ.get(cfg["token_env"], "")
            if token:
                stores[market] = {
                    "domain": cfg["domain"],
                    "token": token,
                    "currency": cfg["currency"],
                }
    return stores


def fetch_fx_rates() -> dict:
    now = datetime.utcnow()
    if _fx_cache["fetched_at"] and (now - _fx_cache["fetched_at"]) < FX_CACHE_TTL:
        log.info(f"Using cached FX rates (fetched {_fx_cache['fetched_at']}, source: {_fx_cache['source']})")
        return _fx_cache["rates"]
    # Try primary API
    try:
        resp = requests.get("https://api.frankfurter.app/latest?from=USD", timeout=10)
        resp.raise_for_status()
        data = resp.json()
        rates = data.get("rates", {})
        rates["USD"] = 1.0
        # Frankfurter doesn't include AED — fetch from backup if missing
        if "AED" not in rates:
            try:
                resp2 = requests.get("https://open.er-api.com/v6/latest/USD", timeout=10)
                resp2.raise_for_status()
                backup_rates = resp2.json().get("rates", {})
                if "AED" in backup_rates:
                    rates["AED"] = backup_rates["AED"]
            except Exception:
                rates["AED"] = 3.6725
        _fx_cache["rates"] = rates
        _fx_cache["fetched_at"] = now
        _fx_cache["source"] = "live"
        log.info(f"FX rates refreshed: AUD={rates.get('AUD')}, GBP={rates.get('GBP')}, CAD={rates.get('CAD')}, EUR={rates.get('EUR')}, AED={rates.get('AED')}")
        return rates
    except Exception as e:
        log.error(f"Frankfurter FX fetch failed: {e}")
    # Try backup API
    try:
        resp = requests.get("https://open.er-api.com/v6/latest/USD", timeout=10)
        resp.raise_for_status()
        data = resp.json()
        rates = data.get("rates", {})
        _fx_cache["rates"] = rates
        _fx_cache["fetched_at"] = now
        _fx_cache["source"] = "live"
        log.info(f"FX rates refreshed from er-api: AUD={rates.get('AUD')}, GBP={rates.get('GBP')}, CAD={rates.get('CAD')}, EUR={rates.get('EUR')}")
        return rates
    except Exception as e:
        log.error(f"Backup FX fetch also failed: {e}")
    if _fx_cache["rates"]:
        log.warning("Using previously cached FX rates")
        _fx_cache["source"] = "cached"
        return _fx_cache["rates"]
    log.error("No FX rates available, using hardcoded fallback")
    _fx_cache["source"] = "fallback"
    return {"USD": 1.0, "AUD": 1.44, "GBP": 0.77, "CAD": 1.39, "EUR": 0.88, "AED": 3.67}


def convert_from_usd(amount: float, to_currency: str, rates: dict) -> float:
    if to_currency == "USD":
        return amount
    rate = rates.get(to_currency)
    if rate is None or rate == 0:
        log.warning(f"No FX rate for {to_currency}, treating as 1:1")
        return amount
    return round(amount * rate, 4)


SKU_ALIASES = {
    "CLERA01": "CLEAR01",
    "MEIP01": "MIEP01",
    "NFS01": "NFS1",
    "SPO1Q": "SP01Q",
}


def normalize_sku(sku: str) -> str:
    norm = sku.upper().strip().replace(" ", "").replace("-", "").replace("_", "")
    return SKU_ALIASES.get(norm, norm)


def parse_sku_part(part: str):
    """Parse a SKU part, handling =QTYn suffix. Returns (base_sku, quantity)."""
    part = part.strip()
    if "=" in part:
        base, suffix = part.rsplit("=", 1)
        suffix_upper = suffix.upper()
        if suffix_upper.startswith("QTY"):
            try:
                qty = int(suffix_upper[3:])
                return base, qty
            except ValueError:
                pass
    return part, 1


def lookup_supplier_cost_usd(sku: str) -> float | None:
    parts = [s.strip() for s in sku.split("+") if s.strip()]
    total = 0.0
    for part in parts:
        base, qty = parse_sku_part(part)
        norm_part = normalize_sku(base)
        found = False
        for s_sku, s_data in SUPPLIER_PRICES.items():
            if normalize_sku(s_sku) == norm_part:
                total += s_data["cost_usd"] * qty
                found = True
                break
        if not found:
            log.warning(f"SKU part '{part}' (normalized: '{norm_part}') not found in supplier list")
            return None
    return total


def shopify_get(domain: str, token: str, endpoint: str, params: dict = None) -> dict:
    url = f"https://{domain}/admin/api/{SHOPIFY_API_VERSION}/{endpoint}.json"
    headers = {"X-Shopify-Access-Token": token}
    resp = requests.get(url, headers=headers, params=params or {}, timeout=30)
    resp.raise_for_status()
    return resp.json()


def fetch_all_products(domain: str, token: str) -> list:
    variants = []
    params = {"limit": 250, "fields": "id,title,variants"}
    endpoint = f"https://{domain}/admin/api/{SHOPIFY_API_VERSION}/products.json"
    headers = {"X-Shopify-Access-Token": token}
    url = endpoint
    while url:
        resp = requests.get(url, headers=headers, params=params, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        for product in data.get("products", []):
            for v in product.get("variants", []):
                if v.get("sku"):
                    variants.append({
                        "product_title": product["title"],
                        "product_id": product["id"],
                        "variant_title": v.get("title", ""),
                        "sku": v["sku"].strip(),
                        "variant_id": v.get("id"),
                        "inventory_item_id": v.get("inventory_item_id"),
                        "price": float(v["price"]) if v.get("price") else None,
                        "compare_at_price": float(v["compare_at_price"]) if v.get("compare_at_price") else None,
                        "weight": v.get("weight"),
                        "weight_unit": v.get("weight_unit"),
                        "grams": v.get("grams"),
                    })
        params = {}
        link = resp.headers.get("Link", "")
        url = None
        if 'rel="next"' in link:
            for part in link.split(","):
                if 'rel="next"' in part:
                    url = part.split("<")[1].split(">")[0]
                    break
    return variants


def fetch_inventory_costs(domain: str, token: str, item_ids: list) -> dict:
    costs = {}
    for i in range(0, len(item_ids), 50):
        batch = item_ids[i:i+50]
        ids_str = ",".join(str(x) for x in batch)
        try:
            data = shopify_get(domain, token, "inventory_items", {"ids": ids_str})
            items = data.get("inventory_items", [])
            if i == 0 and items:
                log.info(f"Sample inventory item response: {json.dumps(items[0])}")
            fetched_ids = set()
            for item in items:
                fetched_ids.add(item["id"])
                cost = item.get("cost")
                if cost is not None and cost != "":
                    costs[item["id"]] = float(cost)
                else:
                    costs[item["id"]] = None
            missing_from_batch = set(batch) - fetched_ids
            log.info(f"Batch {i}: sent {len(batch)}, got {len(fetched_ids)}, missing {len(missing_from_batch)}")
            if missing_from_batch and len(missing_from_batch) <= 10:
                log.warning(f"Batch {i} missing IDs: {list(missing_from_batch)}")
        except Exception as e:
            log.error(f"Failed to fetch inventory batch starting at {i}: {e}")
    return costs


def fetch_us_store_costs() -> dict:
    """Fetch all SKU costs from the US store as the USD source of truth.
    Returns {normalized_sku: cost_usd}."""
    stores = get_stores()
    us_cfg = stores.get("us")
    if not us_cfg:
        log.error("US store not configured, cannot fetch source costs")
        return {}
    domain = us_cfg["domain"]
    token = us_cfg["token"]
    variants = fetch_all_products(domain, token)
    item_ids = [v["inventory_item_id"] for v in variants if v["inventory_item_id"]]
    costs = fetch_inventory_costs(domain, token, item_ids)
    us_costs = {}
    for v in variants:
        inv_id = v["inventory_item_id"]
        cost = costs.get(inv_id)
        if cost is not None and cost > 0:
            norm = normalize_sku(v["sku"])
            if norm not in us_costs:
                us_costs[norm] = cost
    log.info(f"Fetched {len(us_costs)} SKU costs from US store")
    return us_costs


def check_cogs_for_store(market: str, store_cfg: dict, rates: dict, us_costs: dict) -> dict:
    domain = store_cfg["domain"]
    token = store_cfg["token"]
    currency = store_cfg["currency"]
    log.info(f"[{market.upper()}] Fetching products from {domain}...")
    variants = fetch_all_products(domain, token)
    log.info(f"[{market.upper()}] Found {len(variants)} variants with SKUs")
    item_ids = [v["inventory_item_id"] for v in variants if v["inventory_item_id"]]
    no_inv_id = [v["sku"] for v in variants if not v["inventory_item_id"]]
    if no_inv_id:
        log.warning(f"[{market.upper()}] {len(no_inv_id)} variants have no inventory_item_id: {no_inv_id[:10]}")
    costs = fetch_inventory_costs(domain, token, item_ids)
    null_cost_skus = [v["sku"] for v in variants if v["inventory_item_id"] and costs.get(v["inventory_item_id"]) is None]
    if null_cost_skus:
        log.warning(f"[{market.upper()}] {len(null_cost_skus)} variants have null cost from API: {null_cost_skus[:20]}")
    accessible_count = sum(1 for v in variants if v["inventory_item_id"] in costs)
    results = {
        "market": market.upper(),
        "currency": currency,
        "total_skus": accessible_count,
        "matches": [],
        "mismatches": [],
        "missing_from_supplier": [],
        "no_cost_in_shopify": [],
    }
    for v in variants:
        sku = v["sku"]
        inv_id = v["inventory_item_id"]
        if inv_id not in costs:
            continue
        shopify_cost_local = costs.get(inv_id)
        # Look up source cost from US store
        norm = normalize_sku(sku)
        source_cost_usd = us_costs.get(norm)
        if shopify_cost_local is None:
            results["no_cost_in_shopify"].append({
                "sku": sku,
                "product": v["product_title"],
                "supplier_cost_usd": source_cost_usd,
            })
            continue
        if source_cost_usd is None:
            results["missing_from_supplier"].append({
                "sku": sku,
                "product": v["product_title"],
                "shopify_cost_local": shopify_cost_local,
            })
            continue
        supplier_cost_local = convert_from_usd(source_cost_usd, currency, rates)
        diff = round(shopify_cost_local - supplier_cost_local, 2)
        pct_diff = round((diff / supplier_cost_local) * 100, 1) if supplier_cost_local else 0
        entry = {
            "sku": sku,
            "product": v["product_title"],
            "supplier_cost_usd": source_cost_usd,
            "supplier_cost_local": supplier_cost_local,
            "shopify_cost_local": shopify_cost_local,
            "diff_local": diff,
            "diff_pct": pct_diff,
            "currency": currency,
        }
        if abs(diff) <= TOLERANCE_USD or abs(pct_diff) <= TOLERANCE_PCT:
            results["matches"].append(entry)
        else:
            results["mismatches"].append(entry)
    results["mismatches"].sort(key=lambda x: abs(x["diff_local"]), reverse=True)
    return results


def format_slack_message(all_results: list, rates: dict) -> dict:
    fx_source = _fx_cache.get("source", "unknown")
    fx_label = "🟢 Live FX rates" if fx_source == "live" else "🟡 Cached FX rates" if fx_source == "cached" else "🔴 Fallback FX rates (API unavailable)"
    blocks = [
        {"type": "header", "text": {"type": "plain_text", "text": "📦 COGS Check Report", "emoji": True}},
        {"type": "context", "elements": [{"type": "mrkdwn", "text": f"*Source:* US Store (USD costs)  |  *Tolerance:* ${TOLERANCE_USD} / {TOLERANCE_PCT}%  |  {fx_label}"}]},
        {"type": "divider"},
    ]
    total_mismatches = 0
    total_no_cost = 0
    total_missing = 0
    for res in all_results:
        market = res["market"]
        currency = res["currency"]
        rate = rates.get(currency, 1.0)
        mismatches = res["mismatches"]
        total_mismatches += len(mismatches)
        total_no_cost += len(res["no_cost_in_shopify"])
        total_missing += len(res["missing_from_supplier"])
        status = "✅" if not mismatches else f"⚠️ {len(mismatches)} mismatches"
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*{market}* ({currency}, 1 USD = {rate:.4f} {currency})  —  {res['total_skus']} SKUs  |  {status}"}})
        if mismatches:
            lines = []
            for m in mismatches:
                direction = "📈" if m["diff_local"] > 0 else "📉"
                c = m["currency"]
                product_label = f" _{m['product']}_" if m.get("product") else ""
                lines.append(f"{direction} `{m['sku']}` — Shopify: {c} {m['shopify_cost_local']:.2f} vs Supplier: {c} {m['supplier_cost_local']:.2f} (*{m['diff_pct']:+.1f}%*){product_label}")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
        if res["no_cost_in_shopify"]:
            skus = [x["sku"] for x in res["no_cost_in_shopify"][:10]]
            blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": f"🔲 *No cost in Shopify ({len(res['no_cost_in_shopify'])}):* {', '.join(f'`{s}`' for s in skus)}{'...' if len(res['no_cost_in_shopify']) > 10 else ''}"}]})
        blocks.append({"type": "divider"})
    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*Summary:*  {total_mismatches} mismatches  |  {total_no_cost} missing cost in Shopify  |  {total_missing} SKUs not in supplier list"}})
    return {"blocks": blocks, "response_type": "in_channel"}


def run_cogs_check(response_url: str = None, market_filter: str = None, channel_id: str = None):
    try:
        stores = get_stores()
        if not stores:
            msg = "❌ No Shopify stores configured. Set SHOPIFY_STORES env var."
            if response_url:
                requests.post(response_url, json={"response_type": "ephemeral", "text": msg})
            return
        rates = fetch_fx_rates()
        us_costs = fetch_us_store_costs()
        if not us_costs:
            msg = "❌ Could not fetch US store costs as source of truth."
            if response_url:
                requests.post(response_url, json={"response_type": "ephemeral", "text": msg})
            return
        all_results = []
        for market, cfg in stores.items():
            if market == "us":
                continue
            if market_filter and market != market_filter.lower():
                continue
            try:
                result = check_cogs_for_store(market, cfg, rates, us_costs)
                all_results.append(result)
            except Exception as e:
                log.error(f"Error checking {market}: {e}")
                all_results.append({"market": market.upper(), "currency": cfg["currency"], "total_skus": 0, "matches": [], "mismatches": [], "missing_from_supplier": [], "no_cost_in_shopify": [], "error": str(e)})
        message = format_slack_message(all_results, rates)
        if response_url:
            requests.post(response_url, json=message, timeout=10)
        elif channel_id and SLACK_BOT_TOKEN:
            slack_api("chat.postMessage", channel=channel_id, blocks=message["blocks"], text="Daily COGS Check Report")
    except Exception as e:
        log.error(f"COGS check failed: {e}")
        if response_url:
            try:
                requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ COGS check failed: {e}"})
            except Exception:
                pass


@app.route("/", methods=["GET"])
def health():
    return jsonify({"status": "ok", "service": "cogs-checker", "skus_loaded": len(SUPPLIER_PRICES)})


@app.route("/oauth/callback", methods=["GET"])
def oauth_callback():
    """Handle OAuth callback from Shopify app install flow."""
    code = request.args.get("code")
    shop = request.args.get("shop", "")
    if not code or not shop:
        return "Missing code or shop parameter", 400
    # Find which store this is for
    client_id = None
    client_secret = None
    market = None
    for m, cfg in STORE_CONFIG.items():
        if cfg["domain"] == shop and cfg.get("oauth"):
            client_id = os.environ.get(cfg["client_id_env"], "")
            client_secret = os.environ.get(cfg["client_secret_env"], "")
            market = m
            break
    if not client_id:
        return f"Unknown shop: {shop}", 400
    # Exchange code for permanent token
    try:
        resp = requests.post(
            f"https://{shop}/admin/oauth/access_token",
            json={"client_id": client_id, "client_secret": client_secret, "code": code},
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()
        token = data.get("access_token", "")
        scope = data.get("scope", "")
        log.info(f"OAuth install complete for {shop}: scope={scope}")
        # Cache this token permanently
        _oauth_tokens[shop] = {"token": token, "expires_at": datetime.utcnow() + timedelta(days=365)}
        return f"""<h2>✅ {market.upper()} Store Connected</h2>
        <p>Token received with scopes: <code>{scope}</code></p>
        <p><b>Important:</b> Set this as <code>SHOPIFY_TOKEN_UAE</code> in Railway for permanent access:</p>
        <pre>{token}</pre>
        <p>You can close this window.</p>"""
    except Exception as e:
        log.error(f"OAuth token exchange failed: {e}")
        return f"Token exchange failed: {e}", 500


def run_list_skus(response_url: str, market_filter: str):
    try:
        stores = get_stores()
        cfg = stores.get(market_filter)
        if not cfg:
            requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Unknown market `{market_filter}`."})
            return
        domain = cfg["domain"]
        token = cfg["token"]
        variants = fetch_all_products(domain, token)
        item_ids = [v["inventory_item_id"] for v in variants if v["inventory_item_id"]]
        costs = fetch_inventory_costs(domain, token, item_ids)
        accessible = []
        inaccessible = []
        for v in variants:
            inv_id = v["inventory_item_id"]
            cost = costs.get(inv_id)
            label = f"`{v['sku']}` — _{v['product_title']}_"
            if inv_id not in costs:
                inaccessible.append(label)
            elif cost is not None:
                accessible.append(f"{label} ({cfg['currency']} {cost:.2f})")
            else:
                inaccessible.append(f"{label} (null cost)")
        blocks = [
            {"type": "header", "text": {"type": "plain_text", "text": f"📋 {market_filter.upper()} SKU List", "emoji": True}},
            {"type": "context", "elements": [{"type": "mrkdwn", "text": f"*{len(accessible)}* accessible  |  *{len(inaccessible)}* inaccessible (API won't return cost)"}]},
            {"type": "divider"},
        ]
        if accessible:
            lines = [f"✅ *Accessible ({len(accessible)}):*"]
            for line in accessible:
                lines.append(f"• {line}")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
        if inaccessible:
            blocks.append({"type": "divider"})
            lines = [f"🔒 *Inaccessible ({len(inaccessible)}):*"]
            for line in inaccessible:
                lines.append(f"• {line}")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
        requests.post(response_url, json={"blocks": blocks, "response_type": "in_channel"}, timeout=10)
    except Exception as e:
        log.error(f"List SKUs failed: {e}", exc_info=True)
        requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Failed: {e}"})


@app.route("/slack/list-skus", methods=["POST"])
def slack_list_skus():
    response_url = request.form.get("response_url")
    text = request.form.get("text", "").strip().lower()
    if not text:
        return jsonify({"response_type": "ephemeral", "text": "Usage: `/cogs-list au` — list all SKUs for a store"})
    stores = get_stores()
    if text not in stores:
        available = ", ".join(stores.keys())
        return jsonify({"response_type": "ephemeral", "text": f"❌ Unknown market `{text}`. Available: {available}"})
    thread = threading.Thread(target=run_list_skus, args=(response_url, text), daemon=True)
    thread.start()
    return jsonify({"response_type": "ephemeral", "text": f"⏳ Fetching SKU list for *{text.upper()}*..."})


TARGET_MARGIN = float(os.environ.get("TARGET_MARGIN_PCT", "80"))


def run_margin_analysis(response_url: str, market_filter: str):
    try:
        stores = get_stores()
        cfg = stores.get(market_filter)
        if not cfg:
            requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Unknown market `{market_filter}`."})
            return
        domain = cfg["domain"]
        token = cfg["token"]
        currency = cfg["currency"]
        variants = fetch_all_products(domain, token)
        item_ids = [v["inventory_item_id"] for v in variants if v["inventory_item_id"]]
        costs = fetch_inventory_costs(domain, token, item_ids)
        seen_skus = set()
        rows = []
        for v in variants:
            inv_id = v["inventory_item_id"]
            cost = costs.get(inv_id)
            price = v.get("price")
            if cost is None or price is None or price == 0:
                continue
            sku = v["sku"]
            # De-dupe by SKU + product (keep first occurrence)
            key = f"{normalize_sku(sku)}|{v['product_title']}"
            if key in seen_skus:
                continue
            seen_skus.add(key)
            margin = round((price - cost) / price * 100, 1)
            target_price = round(cost / (1 - TARGET_MARGIN / 100), 2)
            price_diff = round(target_price - price, 2)
            rows.append({
                "sku": sku,
                "product": v["product_title"],
                "price": price,
                "cost": cost,
                "margin": margin,
                "target_price": target_price,
                "price_diff": price_diff,
            })
        rows.sort(key=lambda x: x["margin"])
        below_target = [r for r in rows if r["margin"] < TARGET_MARGIN]
        at_or_above = [r for r in rows if r["margin"] >= TARGET_MARGIN]
        avg_margin = round(sum(r["margin"] for r in rows) / len(rows), 1) if rows else 0
        blocks = [
            {"type": "header", "text": {"type": "plain_text", "text": f"📊 Margin Analysis — {market_filter.upper()}", "emoji": True}},
            {"type": "context", "elements": [{"type": "mrkdwn", "text": f"*{len(rows)}* SKUs analyzed  |  *Avg margin:* {avg_margin}%  |  *Target:* {TARGET_MARGIN:.0f}%  |  *Below target:* {len(below_target)}  |  *Currency:* {currency}"}]},
            {"type": "divider"},
        ]
        if below_target:
            lines = [f"⚠️ *Below {TARGET_MARGIN:.0f}% margin ({len(below_target)}):*"]
            for r in below_target:
                icon = "🔴" if r["margin"] < 60 else "🟡" if r["margin"] < TARGET_MARGIN else "🟢"
                lines.append(f"{icon} `{r['sku']}` — Price: {currency} {r['price']:.2f} | Cost: {currency} {r['cost']:.2f} | *Margin: {r['margin']:.1f}%* | {TARGET_MARGIN:.0f}% price: {currency} {r['target_price']:.2f} ({r['price_diff']:+.2f})")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
        if at_or_above:
            blocks.append({"type": "divider"})
            lines = [f"✅ *At or above {TARGET_MARGIN:.0f}% margin ({len(at_or_above)}):*"]
            for r in sorted(at_or_above, key=lambda x: x["margin"]):
                lines.append(f"🟢 `{r['sku']}` — Price: {currency} {r['price']:.2f} | Cost: {currency} {r['cost']:.2f} | *Margin: {r['margin']:.1f}%* — _{r['product']}_")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
        requests.post(response_url, json={"blocks": blocks, "response_type": "in_channel"}, timeout=10)
    except Exception as e:
        log.error(f"Margin analysis failed: {e}", exc_info=True)
        requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Margin analysis failed: {e}"})


@app.route("/slack/margin", methods=["POST"])
def slack_margin():
    response_url = request.form.get("response_url")
    text = request.form.get("text", "").strip().lower()
    if not text:
        return jsonify({"response_type": "ephemeral", "text": "Usage: `/cogs-margin au` — margin analysis for a store"})
    stores = get_stores()
    if text not in stores:
        available = ", ".join(stores.keys())
        return jsonify({"response_type": "ephemeral", "text": f"❌ Unknown market `{text}`. Available: {available}"})
    thread = threading.Thread(target=run_margin_analysis, args=(response_url, text), daemon=True)
    thread.start()
    return jsonify({"response_type": "ephemeral", "text": f"⏳ Running margin analysis for *{text.upper()}*..."})


def run_sync_store(response_url: str, target_market: str):
    """One-time sync: copy US store prices, costs, and weights to target store with FX conversion."""
    try:
        stores = get_stores()
        us_cfg = stores.get("us")
        target_cfg = stores.get(target_market)
        if not us_cfg or not target_cfg:
            requests.post(response_url, json={"response_type": "ephemeral", "text": "❌ US or target store not configured."})
            return
        rates = fetch_fx_rates()
        target_currency = target_cfg["currency"]
        fx_rate = rates.get(target_currency, 1.0)
        log.info(f"Syncing US → {target_market.upper()} at 1 USD = {fx_rate} {target_currency}")
        # Fetch US store data
        us_variants = fetch_all_products(us_cfg["domain"], us_cfg["token"])
        us_item_ids = [v["inventory_item_id"] for v in us_variants if v["inventory_item_id"]]
        us_costs = fetch_inventory_costs(us_cfg["domain"], us_cfg["token"], us_item_ids)
        # Build US SKU reference keyed by (normalized_sku, product_title) and also just sku as fallback
        us_ref_by_product = {}
        us_ref_by_sku = {}
        for v in us_variants:
            norm = normalize_sku(v["sku"])
            inv_id = v["inventory_item_id"]
            cost = us_costs.get(inv_id)
            if v.get("price") and cost:
                entry = {
                    "price": v["price"],
                    "compare_at_price": v.get("compare_at_price"),
                    "cost": cost,
                    "weight": v.get("weight"),
                    "weight_unit": v.get("weight_unit"),
                    "grams": v.get("grams"),
                }
                key = f"{norm}|{v['product_title']}"
                if key not in us_ref_by_product:
                    us_ref_by_product[key] = entry
                if norm not in us_ref_by_sku:
                    us_ref_by_sku[norm] = entry
        log.info(f"US reference: {len(us_ref_by_sku)} unique SKUs, {len(us_ref_by_product)} SKU+product combos")
        # Fetch target store data
        target_domain = target_cfg["domain"]
        target_token = target_cfg["token"]
        target_variants = fetch_all_products(target_domain, target_token)
        target_item_ids = [v["inventory_item_id"] for v in target_variants if v["inventory_item_id"]]
        target_costs = fetch_inventory_costs(target_domain, target_token, target_item_ids)
        results = []
        updated_ids = set()
        for v in target_variants:
            norm = normalize_sku(v["sku"])
            inv_id = v["inventory_item_id"]
            variant_id = v.get("variant_id")
            if not variant_id or inv_id in updated_ids:
                continue
            # Try matching by SKU + product title first, fall back to SKU only
            key = f"{norm}|{v['product_title']}"
            us_data = us_ref_by_product.get(key) or us_ref_by_sku.get(norm)
            if not us_data:
                continue
            converted_price = round(us_data["price"] * fx_rate, 2)
            converted_cost = round(us_data["cost"] * fx_rate, 2)
            converted_compare = round(us_data["compare_at_price"] * fx_rate, 2) if us_data.get("compare_at_price") else None
            try:
                # Update cost via inventory item (works with OAuth tokens)
                shopify_put(target_domain, target_token, f"inventory_items/{inv_id}", {"inventory_item": {"id": inv_id, "cost": str(converted_cost)}})
                # Try updating price via GraphQL
                price_updated = False
                try:
                    gid = f"gid://shopify/ProductVariant/{variant_id}"
                    product_gid = f"gid://shopify/Product/{v.get('product_id', '')}"
                    mutation = """
                    mutation variantsBulkUpdate($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
                        productVariantsBulkUpdate(productId: $productId, variants: $variants) {
                            productVariants { id }
                            userErrors { field message }
                        }
                    }"""
                    variant_input = {"id": gid, "price": str(converted_price)}
                    if converted_compare:
                        variant_input["compareAtPrice"] = str(converted_compare)
                    gql_result = shopify_graphql(target_domain, target_token, mutation, {"productId": product_gid, "variants": [variant_input]})
                    user_errors = gql_result.get("data", {}).get("productVariantsBulkUpdate", {}).get("userErrors", [])
                    if not user_errors:
                        price_updated = True
                except Exception:
                    pass
                if price_updated:
                    results.append(f"✅ `{v['sku']}` — Price: {target_currency} {converted_price:.2f} | Cost: {target_currency} {converted_cost:.2f}")
                else:
                    results.append(f"🟡 `{v['sku']}` — Cost: {target_currency} {converted_cost:.2f} ✅ | Price: {target_currency} {converted_price:.2f} ⚠️ needs manual update")
                updated_ids.add(inv_id)
            except Exception as e:
                results.append(f"❌ `{v['sku']}` — {e}")
        if not results:
            requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ No matching SKUs found between US and {target_market.upper()} stores."})
            return
        header = f"*Synced US → {target_market.upper()}* (1 USD = {fx_rate} {target_currency}) — {len([r for r in results if r.startswith('✅')])} updated\n"
        msg = header + "\n".join(results)
        # Split long messages
        if len(msg) > 3900:
            msg = header + "\n".join(results[:50]) + f"\n_...and {len(results) - 50} more_"
        requests.post(response_url, json={"response_type": "in_channel", "text": msg}, timeout=10)
    except Exception as e:
        log.error(f"Store sync failed: {e}", exc_info=True)
        requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Sync failed: {e}"})


@app.route("/slack/sync-store", methods=["POST"])
def slack_sync_store():
    response_url = request.form.get("response_url")
    text = request.form.get("text", "").strip().lower()
    if not text or text == "us":
        return jsonify({"response_type": "ephemeral", "text": "Usage: `/cogs-sync uae` — sync US store prices, costs, and weights to target store"})
    stores = get_stores()
    if text not in stores:
        available = ", ".join(k for k in stores.keys() if k != "us")
        return jsonify({"response_type": "ephemeral", "text": f"❌ Unknown market `{text}`. Available: {available}"})
    thread = threading.Thread(target=run_sync_store, args=(response_url, text), daemon=True)
    thread.start()
    return jsonify({"response_type": "ephemeral", "text": f"⏳ Syncing US → *{text.upper()}*... This may take a while."})


def run_price_csv(channel_id: str, target_market: str):
    """Generate a Shopify product CSV with converted prices for import."""
    try:
        import csv as csv_mod
        stores = get_stores()
        us_cfg = stores.get("us")
        target_cfg = stores.get(target_market)
        if not us_cfg or not target_cfg:
            slack_api("chat.postMessage", channel=channel_id, text="❌ US or target store not configured.")
            return
        rates = fetch_fx_rates()
        target_currency = target_cfg["currency"]
        fx_rate = rates.get(target_currency, 1.0)
        # Fetch US data
        us_variants = fetch_all_products(us_cfg["domain"], us_cfg["token"])
        us_item_ids = [v["inventory_item_id"] for v in us_variants if v["inventory_item_id"]]
        us_costs = fetch_inventory_costs(us_cfg["domain"], us_cfg["token"], us_item_ids)
        us_ref = {}
        for v in us_variants:
            norm = normalize_sku(v["sku"])
            inv_id = v["inventory_item_id"]
            cost = us_costs.get(inv_id)
            if norm not in us_ref and v.get("price") and cost:
                us_ref[norm] = {"price": v["price"], "compare_at_price": v.get("compare_at_price"), "cost": cost}
        # Fetch target store variants
        target_variants = fetch_all_products(target_cfg["domain"], target_cfg["token"])
        # Build CSV
        output = io.StringIO()
        writer = csv_mod.writer(output)
        writer.writerow(["Handle", "Title", "Variant SKU", "Variant Price", "Variant Compare At Price", "Variant Cost per item"])
        seen = set()
        for v in target_variants:
            norm = normalize_sku(v["sku"])
            us_data = us_ref.get(norm)
            if not us_data:
                continue
            key = f"{v['product_id']}|{v['variant_id']}"
            if key in seen:
                continue
            seen.add(key)
            converted_price = round(us_data["price"] * fx_rate, 2)
            converted_cost = round(us_data["cost"] * fx_rate, 2)
            converted_compare = round(us_data["compare_at_price"] * fx_rate, 2) if us_data.get("compare_at_price") else ""
            handle = v["product_title"].lower().replace(" ", "-").replace("|", "").replace("®", "").replace("™", "").strip("-")
            writer.writerow([handle, v["product_title"], v["sku"], converted_price, converted_compare, converted_cost])
        csv_content = output.getvalue()
        # Upload to Slack
        resp = requests.post(
            "https://slack.com/api/files.upload",
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
            data={"channels": channel_id, "filename": f"prices_{target_market}_{target_currency}.csv", "title": f"Price CSV — {target_market.upper()} ({target_currency}, 1 USD = {fx_rate})"},
            files={"file": ("prices.csv", csv_content, "text/csv")},
            timeout=30,
        )
        if not resp.json().get("ok"):
            log.error(f"CSV upload failed: {resp.json().get('error')}")
            slack_api("chat.postMessage", channel=channel_id, text=f"❌ CSV upload failed: {resp.json().get('error')}")
    except Exception as e:
        log.error(f"Price CSV generation failed: {e}", exc_info=True)
        slack_api("chat.postMessage", channel=channel_id, text=f"❌ CSV generation failed: {e}")


@app.route("/slack/test-write", methods=["POST"])
def slack_test_write():
    """Test if we can write to the UAE store — tries a single variant price update."""
    response_url = request.form.get("response_url")
    text = request.form.get("text", "").strip().lower()
    if not text:
        return jsonify({"response_type": "ephemeral", "text": "Usage: `/cogs-test uae`"})
    stores = get_stores()
    cfg = stores.get(text)
    if not cfg:
        return jsonify({"response_type": "ephemeral", "text": f"❌ Unknown market `{text}`."})

    def run_test(response_url, market, cfg):
        try:
            domain = cfg["domain"]
            token = cfg["token"]
            variants = fetch_all_products(domain, token)
            if not variants:
                requests.post(response_url, json={"response_type": "ephemeral", "text": "❌ No variants found."})
                return
            v = variants[0]
            variant_id = v["variant_id"]
            current_price = v["price"]
            lines = [f"*Testing write access to {market.upper()}*", f"Variant: `{v['sku']}` — {v['product_title']}", f"Current price: {current_price}", ""]
            # Test 1: REST PUT variant (set same price)
            try:
                url = f"https://{domain}/admin/api/{SHOPIFY_API_VERSION}/variants/{variant_id}.json"
                headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}
                resp = requests.put(url, headers=headers, json={"variant": {"id": variant_id, "price": str(current_price)}}, timeout=15)
                lines.append(f"REST PUT /variants/{variant_id}: *{resp.status_code}*")
                if resp.status_code != 200:
                    lines.append(f"Response: `{resp.text[:300]}`")
            except Exception as e:
                lines.append(f"REST PUT variant: ❌ {e}")
            # Test 2: GraphQL productVariantsBulkUpdate
            try:
                gid = f"gid://shopify/ProductVariant/{variant_id}"
                product_gid = f"gid://shopify/Product/{v.get('product_id', '')}"
                mutation = """
                mutation($productId: ID!, $variants: [ProductVariantsBulkInput!]!) {
                    productVariantsBulkUpdate(productId: $productId, variants: $variants) {
                        productVariants { id }
                        userErrors { field message }
                    }
                }"""
                result = shopify_graphql(domain, token, mutation, {"productId": product_gid, "variants": [{"id": gid, "price": str(current_price)}]})
                user_errors = result.get("data", {}).get("productVariantsBulkUpdate", {}).get("userErrors", [])
                if user_errors:
                    lines.append(f"GraphQL productVariantsBulkUpdate: ⚠️ userErrors: {user_errors}")
                else:
                    lines.append(f"GraphQL productVariantsBulkUpdate: ✅ success")
            except Exception as e:
                lines.append(f"GraphQL productVariantsBulkUpdate: ❌ {e}")
            # Test 3: REST PUT inventory_items (cost)
            try:
                inv_id = v["inventory_item_id"]
                item_ids = [inv_id]
                costs = fetch_inventory_costs(domain, token, item_ids)
                current_cost = costs.get(inv_id)
                if current_cost is not None:
                    url = f"https://{domain}/admin/api/{SHOPIFY_API_VERSION}/inventory_items/{inv_id}.json"
                    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}
                    resp = requests.put(url, headers=headers, json={"inventory_item": {"id": inv_id, "cost": str(current_cost)}}, timeout=15)
                    lines.append(f"REST PUT inventory_items/{inv_id} (cost): *{resp.status_code}*")
                else:
                    lines.append(f"REST PUT inventory cost: skipped (no cost)")
            except Exception as e:
                lines.append(f"REST PUT inventory cost: ❌ {e}")
            requests.post(response_url, json={"response_type": "in_channel", "text": "\n".join(lines)})
        except Exception as e:
            requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Test failed: {e}"})

    thread = threading.Thread(target=run_test, args=(response_url, text, cfg), daemon=True)
    thread.start()
    return jsonify({"response_type": "ephemeral", "text": f"⏳ Testing write access to *{text.upper()}*..."})


@app.route("/slack/price-csv", methods=["POST"])
def slack_price_csv():
    response_url = request.form.get("response_url")
    channel_id = request.form.get("channel_id", "")
    text = request.form.get("text", "").strip().lower()
    if not text or text == "us":
        return jsonify({"response_type": "ephemeral", "text": "Usage: `/cogs-csv uae` — generate price CSV for Shopify import"})
    stores = get_stores()
    if text not in stores:
        available = ", ".join(k for k in stores.keys() if k != "us")
        return jsonify({"response_type": "ephemeral", "text": f"❌ Unknown market `{text}`. Available: {available}"})
    thread = threading.Thread(target=run_price_csv, args=(channel_id, text), daemon=True)
    thread.start()
    return jsonify({"response_type": "ephemeral", "text": f"⏳ Generating price CSV for *{text.upper()}*..."})


@app.route("/slack/cogs-check", methods=["POST"])
def slack_cogs_check():
    response_url = request.form.get("response_url")
    text = request.form.get("text", "").strip().lower()
    market_filter = text if text else None
    stores = get_stores()
    if market_filter and market_filter not in stores:
        available = ", ".join(stores.keys())
        return jsonify({"response_type": "ephemeral", "text": f"❌ Unknown market `{market_filter}`. Available: {available}"})
    thread = threading.Thread(target=run_cogs_check, args=(response_url, market_filter), daemon=True)
    thread.start()
    scope = f"*{market_filter.upper()}*" if market_filter else "*all stores*"
    return jsonify({"response_type": "ephemeral", "text": f"⏳ Checking COGS for {scope}... Results incoming."})


def shopify_put(domain: str, token: str, endpoint: str, payload: dict) -> dict:
    url = f"https://{domain}/admin/api/{SHOPIFY_API_VERSION}/{endpoint}.json"
    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}
    resp = requests.put(url, headers=headers, json=payload, timeout=30)
    resp.raise_for_status()
    return resp.json()


def shopify_graphql(domain: str, token: str, query: str, variables: dict = None) -> dict:
    url = f"https://{domain}/admin/api/{SHOPIFY_API_VERSION}/graphql.json"
    headers = {"X-Shopify-Access-Token": token, "Content-Type": "application/json"}
    payload = {"query": query}
    if variables:
        payload["variables"] = variables
    resp = requests.post(url, headers=headers, json=payload, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    if data.get("errors"):
        raise Exception(f"GraphQL errors: {data['errors']}")
    return data


def run_update_price(response_url: str, sku_filter: str = None, market_filter: str = None):
    try:
        stores = get_stores()
        rates = fetch_fx_rates()
        us_costs = fetch_us_store_costs()
        if not us_costs:
            requests.post(response_url, json={"response_type": "ephemeral", "text": "❌ Could not fetch US store costs."})
            return
        if sku_filter:
            norm_filter = normalize_sku(sku_filter)
            if norm_filter not in us_costs:
                requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ SKU `{sku_filter}` not found in US store."})
                return
        results = []
        for market, cfg in stores.items():
            if market == "us":
                continue
            if market_filter and market != market_filter.lower():
                continue
            domain = cfg["domain"]
            token = cfg["token"]
            currency = cfg["currency"]
            fx_rate = rates.get(currency, 1.0)
            log.info(f"[{market.upper()}] Update using FX rate: 1 USD = {fx_rate} {currency}")
            variants = fetch_all_products(domain, token)
            all_item_ids = [v["inventory_item_id"] for v in variants if v["inventory_item_id"]]
            costs = fetch_inventory_costs(domain, token, all_item_ids)
            if sku_filter:
                matched = [v for v in variants if normalize_sku(v["sku"]) == normalize_sku(sku_filter)]
            else:
                matched = [v for v in variants if normalize_sku(v["sku"]) in us_costs]
            skipped_match = 0
            skipped_no_cost = []
            skipped_no_supplier = 0
            updated_ids = set()
            for v in matched:
                sku = v["sku"]
                inv_id = v["inventory_item_id"]
                if inv_id in updated_ids:
                    continue
                norm = normalize_sku(sku)
                s_cost_usd = us_costs.get(norm)
                if s_cost_usd is None:
                    skipped_no_supplier += 1
                    continue
                target_cost = round(convert_from_usd(s_cost_usd, currency, rates), 2)
                current_cost = costs.get(inv_id)
                if current_cost is None:
                    skipped_no_cost.append(f"{sku} (inv_id={inv_id})")
                    continue
                diff = round(current_cost - target_cost, 2)
                pct_diff = round((diff / target_cost) * 100, 1) if target_cost else 0
                if abs(diff) <= TOLERANCE_USD or abs(pct_diff) <= TOLERANCE_PCT:
                    skipped_match += 1
                    continue
                log.info(f"[{market.upper()}] Will update {sku} (inv_id={inv_id}): {currency} {current_cost:.4f} -> {currency} {target_cost:.4f} (diff={diff}, pct={pct_diff}%)")
                try:
                    shopify_put(domain, token, f"inventory_items/{inv_id}", {"inventory_item": {"id": inv_id, "cost": str(target_cost)}})
                    results.append(f"✅ *{market.upper()}* `{sku}` {currency} {current_cost:.2f} → {currency} {target_cost:.2f} (was {pct_diff:+.1f}%)")
                    updated_ids.add(inv_id)
                except Exception as e:
                    log.error(f"[{market.upper()}] Update failed for {sku} (inv_id={inv_id}): {e}")
                    results.append(f"❌ *{market.upper()}* `{sku}` failed: {e}")
            log.info(f"[{market.upper()}] Summary: {len(matched)} matched variants, {skipped_match} within tolerance, {len(skipped_no_cost)} inaccessible, {skipped_no_supplier} no supplier price")
            if skipped_no_cost:
                log.warning(f"[{market.upper()}] Inaccessible variants (API won't return cost): {skipped_no_cost[:20]}")
        if not results:
            if sku_filter:
                requests.post(response_url, json={"response_type": "ephemeral", "text": f"✅ No updates needed for `{sku_filter}` — all within tolerance."})
            else:
                requests.post(response_url, json={"response_type": "ephemeral", "text": f"✅ All costs already match for *{market_filter.upper()}*."})
            return
        header = f"*Updated `{sku_filter}`*" if sku_filter else f"*Updated all SKUs*"
        msg = header + f" ({len(results)} changes)\n" + "\n".join(results)
        requests.post(response_url, json={"response_type": "in_channel", "text": msg})
    except Exception as e:
        log.error(f"Update price failed: {e}")
        requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Update failed: {e}"})


def run_update_us_from_invoice(response_url: str, channel_id: str, sku_filter: str = None):
    """Update US Shopify costs to match the most recent invoice upload for this channel."""
    try:
        cache = _last_invoice_check.get(channel_id)
        if not cache:
            requests.post(response_url, json={"response_type": "ephemeral", "text": "❌ No invoice uploaded yet. Upload an invoice file (filename with 'INV') first."})
            return
        invoice_data = cache["invoice_data"]
        stores = get_stores()
        us_cfg = stores.get("us")
        if not us_cfg:
            requests.post(response_url, json={"response_type": "ephemeral", "text": "❌ US store not configured."})
            return
        domain = us_cfg["domain"]
        token = us_cfg["token"]
        # Fetch current US variants and their costs
        variants = fetch_all_products(domain, token)
        item_ids = [v["inventory_item_id"] for v in variants if v["inventory_item_id"]]
        costs = fetch_inventory_costs(domain, token, item_ids)
        # Determine which invoice SKUs to apply
        if sku_filter:
            norm_filter = normalize_sku(sku_filter)
            if norm_filter not in invoice_data:
                requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ SKU `{sku_filter}` not found in latest invoice ({cache['filename']})."})
                return
            target_norm_skus = {norm_filter}
        else:
            target_norm_skus = cache.get("mismatch_norm_skus", set())
            if not target_norm_skus:
                requests.post(response_url, json={"response_type": "ephemeral", "text": f"✅ No mismatches in latest invoice ({cache['filename']}) — nothing to update."})
                return
        results = []
        updated_ids = set()
        skipped_no_variant = []
        for v in variants:
            norm = normalize_sku(v["sku"])
            if norm not in target_norm_skus:
                continue
            inv_id = v["inventory_item_id"]
            if inv_id in updated_ids or not inv_id:
                continue
            invoice_entry = invoice_data.get(norm)
            if not invoice_entry:
                continue
            target_cost = invoice_entry["unit_price"]
            if target_cost <= 0:
                continue
            current_cost = costs.get(inv_id)
            if current_cost is None:
                skipped_no_variant.append(f"{v['sku']} (inv_id={inv_id})")
                continue
            diff = round(current_cost - target_cost, 2)
            pct_diff = round((diff / target_cost) * 100, 1) if target_cost else 0
            if abs(diff) <= TOLERANCE_USD or abs(pct_diff) <= TOLERANCE_PCT:
                continue
            log.info(f"[US] Update from invoice: {v['sku']} (inv_id={inv_id}): ${current_cost:.4f} → ${target_cost:.4f} (was {pct_diff:+.1f}%)")
            try:
                shopify_put(domain, token, f"inventory_items/{inv_id}", {"inventory_item": {"id": inv_id, "cost": str(target_cost)}})
                results.append(f"✅ *US* `{v['sku']}` ${current_cost:.2f} → ${target_cost:.2f} (was {pct_diff:+.1f}%)")
                updated_ids.add(inv_id)
            except Exception as e:
                log.error(f"[US] Update failed for {v['sku']} (inv_id={inv_id}): {e}")
                results.append(f"❌ *US* `{v['sku']}` failed: {e}")
        if not results:
            requests.post(response_url, json={"response_type": "ephemeral", "text": "✅ No US updates needed — all costs within tolerance of invoice prices."})
            return
        header = f"*Updated US Shopify from invoice `{cache['filename']}`* ({len(results)} changes)\n"
        msg = header + "\n".join(results)
        if skipped_no_variant:
            msg += f"\n\n_Note: {len(skipped_no_variant)} variants had inaccessible inventory items_"
        requests.post(response_url, json={"response_type": "in_channel", "text": msg})
    except Exception as e:
        log.error(f"US update from invoice failed: {e}", exc_info=True)
        requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Update failed: {e}"})


@app.route("/slack/update-price", methods=["POST"])
def slack_update_price():
    response_url = request.form.get("response_url")
    channel_id = request.form.get("channel_id", "")
    text = request.form.get("text", "").strip()
    parts = text.split()
    stores = get_stores()
    markets = set(stores.keys())
    if len(parts) == 0:
        return jsonify({"response_type": "ephemeral", "text": "Usage:\n`/cogs-update SKU` — update SKU in all stores (except US)\n`/cogs-update SKU au` — update SKU in AU only\n`/cogs-update au` — update all SKUs in AU\n`/cogs-update us` — update US Shopify costs from last uploaded invoice\n`/cogs-update SKU us` — update specific SKU in US from invoice"})
    if len(parts) == 1:
        arg = parts[0].lower()
        if arg == "us":
            thread = threading.Thread(target=run_update_us_from_invoice, args=(response_url, channel_id, None), daemon=True)
            thread.start()
            return jsonify({"response_type": "ephemeral", "text": "⏳ Updating US Shopify costs from latest invoice..."})
        if arg in markets:
            thread = threading.Thread(target=run_update_price, args=(response_url, None, arg), daemon=True)
            thread.start()
            return jsonify({"response_type": "ephemeral", "text": f"⏳ Updating all SKU costs in *{arg.upper()}*... This may take a while."})
        else:
            sku = parts[0].upper()
            thread = threading.Thread(target=run_update_price, args=(response_url, sku, None), daemon=True)
            thread.start()
            return jsonify({"response_type": "ephemeral", "text": f"⏳ Updating `{sku}` cost in *all stores*..."})
    if len(parts) == 2:
        sku = parts[0].upper()
        market = parts[1].lower()
        if market == "us":
            thread = threading.Thread(target=run_update_us_from_invoice, args=(response_url, channel_id, sku), daemon=True)
            thread.start()
            return jsonify({"response_type": "ephemeral", "text": f"⏳ Updating `{sku}` in US Shopify from latest invoice..."})
        if market not in markets:
            available = ", ".join(markets)
            return jsonify({"response_type": "ephemeral", "text": f"❌ Unknown market `{market}`. Available: {available}"})
        thread = threading.Thread(target=run_update_price, args=(response_url, sku, market), daemon=True)
        thread.start()
        return jsonify({"response_type": "ephemeral", "text": f"⏳ Updating `{sku}` cost in *{market.upper()}*..."})
    return jsonify({"response_type": "ephemeral", "text": "Usage:\n`/cogs-update SKU` — update SKU in all stores\n`/cogs-update SKU au` — update SKU in AU only\n`/cogs-update au` — update all SKUs in AU\n`/cogs-update us` — update US Shopify costs from last uploaded invoice"})


import re
import io
from collections import defaultdict

SLACK_BOT_TOKEN = os.environ.get("SLACK_BOT_TOKEN", "")
SLACK_CHANNEL_ID = os.environ.get("SLACK_CHANNEL_ID", "")
INVOICE_CHANNEL = os.environ.get("INVOICE_CHANNEL", "cogs-checker")

# Track processed events to avoid duplicates
_processed_events = set()

NON_PRODUCT_KEYWORDS = [
    "package parcel", "parcels assemble", "assemble cost",
    "shipping cost", "charge the shipping", "customs clearance",
    "exchange rate", "total",
]


def is_non_product_row(text: str) -> bool:
    text_lower = text.lower()
    return any(kw in text_lower for kw in NON_PRODUCT_KEYWORDS)


def slack_api(method: str, **kwargs):
    # Some Slack methods need form data, others need JSON
    form_methods = {"files.info"}
    if method in form_methods:
        resp = requests.post(
            f"https://slack.com/api/{method}",
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
            data=kwargs,
            timeout=15,
        )
    else:
        resp = requests.post(
            f"https://slack.com/api/{method}",
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"},
            json=kwargs,
            timeout=15,
        )
    data = resp.json()
    if not data.get("ok"):
        log.error(f"Slack API {method} failed: {data.get('error')}")
    return data


def download_slack_file(url: str) -> bytes:
    resp = requests.get(url, headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"}, timeout=30)
    resp.raise_for_status()
    return resp.content


def build_known_skus() -> list:
    """Build sorted list of known SKUs (longest first for greedy matching)."""
    skus = set()
    for sku in SUPPLIER_PRICES.keys():
        skus.add(sku.upper())
    # Add common aliases/variants
    for alias in SKU_ALIASES.keys():
        skus.add(alias.upper())
    return sorted(skus, key=len, reverse=True)


KNOWN_SKUS = build_known_skus()


def split_concatenated_skus(text: str) -> list:
    """Split a concatenated string like 'PEP_01MIK_03' into known SKUs.
    Works on the normalized (no underscores/hyphens) version, then maps back.
    Returns list of (sku, qty) tuples."""
    # Normalize the input for matching
    norm_text = text.upper().strip().replace("_", "").replace("-", "")
    # Build normalized known SKUs mapped to originals
    norm_to_orig = {}
    for known in KNOWN_SKUS:
        norm_known = known.replace("_", "").replace("-", "")
        if norm_known not in norm_to_orig:
            norm_to_orig[norm_known] = known
    # Sort by length descending for greedy matching
    sorted_norms = sorted(norm_to_orig.keys(), key=len, reverse=True)
    results = []
    pos = 0
    while pos < len(norm_text):
        matched = False
        for norm_known in sorted_norms:
            if norm_text[pos:].startswith(norm_known):
                results.append((norm_to_orig[norm_known], 1))
                pos += len(norm_known)
                matched = True
                break
        if not matched:
            log.warning(f"Could not match SKU in concatenated string at pos {pos}: '{norm_text[pos:]}' (original: '{text}')")
            break
    return results


def parse_packing_list(wb) -> dict:
    """Parse packing list Excel. Returns {normalized_sku: total_qty}."""
    totals = defaultdict(int)
    for sheet in wb.sheetnames:
        ws = wb[sheet]
        sheet_count = 0
        for row in ws.iter_rows(min_row=2, values_only=True):
            for cell in row:
                if cell is None:
                    continue
                cell_str = str(cell).strip()
                if not cell_str:
                    continue
                # Try SKU * QTY pattern first (e.g. NFS1*1, MIK_01 * 3)
                matches = re.findall(r'([A-Za-z0-9_\-]+)\s*\*\s*(\d+)', cell_str)
                if matches:
                    for sku, qty in matches:
                        norm = normalize_sku(sku)
                        totals[norm] += int(qty)
                        sheet_count += int(qty)
                else:
                    # Try concatenated SKU format (e.g. PEP_01MIK_03, BIO-MASKMIK_01)
                    # Skip short strings, numbers, country codes, headers
                    skip_values = {"tracking no", "tracking no.", "cn", "attention", "weight", "fee", "gb", "au", "us", "ca", "nz", "sg", "ae", "usa"}
                    if (re.match(r'^[A-Za-z]', cell_str) and len(cell_str) >= 4
                            and cell_str.lower() not in skip_values
                            and not re.match(r'^\d', cell_str)):
                        split_results = split_concatenated_skus(cell_str)
                        if split_results:
                            for sku, qty in split_results:
                                norm = normalize_sku(sku)
                                totals[norm] += qty
                                sheet_count += qty
        if sheet_count > 0:
            log.info(f"  Sheet '{sheet}': {sheet_count} units")
    return dict(totals)


def parse_invoice(wb) -> dict:
    """Parse invoice Excel. Returns {normalized_sku: {qty, unit_price, line_total, name}}.
    Only uses the first sheet with valid header structure to avoid summary sheet contamination."""
    items = {}
    for sheet in wb.sheetnames:
        ws = wb[sheet]
        header_row = None
        sku_col = None
        qty_col = None
        price_col = None
        name_col = None
        cost_col = None
        # Find header row
        for i, row in enumerate(ws.iter_rows(min_row=1, values_only=True), 1):
            row_strs = [str(c).strip().upper() if c else "" for c in row]
            for j, val in enumerate(row_strs):
                if val in ("MARKS", "SKU"):
                    sku_col = j
                if "QTY" in val:
                    qty_col = j
                if "UNIT" in val and "PRICE" in val and "RMB" not in val:
                    price_col = j
                if "COMMODITY" in val or "SPECIFICATION" in val:
                    name_col = j
                if val == "ITEM COST (USD)" or (val.startswith("ITEM COST") and "USD" in val):
                    cost_col = j
            if sku_col is not None and qty_col is not None and price_col is not None:
                header_row = i
                break
        if header_row is None:
            log.info(f"Sheet '{sheet}': no valid header row found, skipping")
            continue
        log.info(f"Sheet '{sheet}': parsing from row {header_row+1} (sku_col={sku_col}, qty_col={qty_col}, price_col={price_col}, cost_col={cost_col})")
        for row in ws.iter_rows(min_row=header_row + 1, values_only=True):
            cells = list(row)
            if sku_col >= len(cells):
                continue
            sku_raw = cells[sku_col]
            if sku_raw is None:
                continue
            sku_str = str(sku_raw).strip()
            if not sku_str or not re.match(r'^[A-Za-z]', sku_str):
                row_text = " ".join(str(c) for c in cells if c)
                if is_non_product_row(row_text):
                    continue
                continue
            row_text = " ".join(str(c) for c in cells if c)
            if is_non_product_row(row_text):
                continue
            norm = normalize_sku(sku_str)
            qty = 0
            if qty_col is not None and qty_col < len(cells) and cells[qty_col] is not None:
                try:
                    qty = int(float(str(cells[qty_col]).replace(",", "")))
                except (ValueError, TypeError):
                    pass
            unit_price = 0.0
            if price_col is not None and price_col < len(cells) and cells[price_col] is not None:
                try:
                    price_str = str(cells[price_col]).replace("US$", "").replace("$", "").replace(",", "").strip()
                    unit_price = float(price_str)
                except (ValueError, TypeError):
                    pass
            line_total = 0.0
            if cost_col is not None and cost_col < len(cells) and cells[cost_col] is not None:
                try:
                    cost_str = str(cells[cost_col]).replace("US$", "").replace("$", "").replace(",", "").strip()
                    line_total = float(cost_str)
                except (ValueError, TypeError):
                    pass
            name = ""
            if name_col is not None and name_col < len(cells) and cells[name_col] is not None:
                name = str(cells[name_col]).strip()
            if norm in items:
                log.warning(f"Sheet '{sheet}': duplicate SKU {sku_str} — existing qty={items[norm]['qty']} price={items[norm]['unit_price']}, new qty={qty} price={unit_price} (keeping first)")
                continue
            items[norm] = {
                "sku_raw": sku_str,
                "name": name,
                "qty": qty,
                "unit_price": unit_price,
                "line_total": line_total,
                "source_sheet": sheet,
            }
        # Only use the first sheet with a valid header — stop iterating
        if items:
            log.info(f"Parsed {len(items)} items from sheet '{sheet}', skipping remaining sheets")
            break
    return items


def classify_file(filename: str) -> str:
    """Classify file as 'invoice' or 'packing' based on filename."""
    name_upper = filename.upper()
    if "INV" in name_upper:
        return "invoice"
    if "WW" in name_upper or "USA" in name_upper or "US" in name_upper:
        return "packing"
    return "unknown"


def run_invoice_check(channel: str, file_urls: list):
    try:
        from openpyxl import load_workbook
        packing_totals = defaultdict(int)
        invoice_data = None
        packing_files = []
        invoice_file = None
        for url, filename in file_urls:
            file_type = classify_file(filename)
            if file_type == "invoice" and invoice_file is None:
                invoice_file = (url, filename)
            elif file_type == "packing":
                packing_files.append((url, filename))
            else:
                log.warning(f"Could not classify file: {filename}")
        if invoice_file is None:
            slack_api("chat.postMessage", channel=channel, text="❌ Could not identify an invoice file (filename must contain 'INV').")
            return
        if not packing_files:
            slack_api("chat.postMessage", channel=channel, text="❌ Could not identify packing list files (filenames must contain 'WW', 'USA', or 'US').")
            return
        # Parse invoice
        log.info(f"Downloading invoice: {invoice_file[1]}...")
        content = download_slack_file(invoice_file[0])
        wb = load_workbook(io.BytesIO(content), data_only=True)
        invoice_data = parse_invoice(wb)
        log.info(f"Parsed invoice: {len(invoice_data)} SKUs")
        # Parse packing lists
        for url, filename in packing_files:
            log.info(f"Downloading packing list: {filename}...")
            content = download_slack_file(url)
            wb = load_workbook(io.BytesIO(content), data_only=True)
            pl = parse_packing_list(wb)
            for sku, qty in pl.items():
                packing_totals[sku] += qty
            log.info(f"Parsed packing list {filename}: {len(pl)} SKUs, {sum(pl.values())} total units")
        # Cross-check
        all_skus = set(packing_totals.keys()) | set(invoice_data.keys())
        qty_matches = []
        qty_mismatches = []
        only_in_packing = []
        only_in_invoice = []
        total_expected_cost = 0.0
        total_invoice_cost = 0.0
        for sku in sorted(all_skus):
            pl_qty = packing_totals.get(sku, 0)
            inv = invoice_data.get(sku)
            inv_qty = inv["qty"] if inv else 0
            inv_price = inv["unit_price"] if inv else 0
            inv_line = inv["line_total"] if inv else 0
            sku_label = inv["sku_raw"] if inv else sku
            if inv:
                total_invoice_cost += inv_line
                expected_line = round(pl_qty * inv_price, 2)
                total_expected_cost += expected_line
            if sku in packing_totals and sku not in invoice_data:
                only_in_packing.append(f"`{sku}` ({pl_qty} units)")
                continue
            if sku not in packing_totals and sku in invoice_data:
                if inv_qty > 0:
                    only_in_invoice.append(f"`{sku_label}` ({inv_qty} units, ${inv_line:.2f})")
                continue
            if pl_qty == inv_qty:
                qty_matches.append(sku_label)
            else:
                qty_mismatches.append({
                    "sku": sku_label,
                    "packing_qty": pl_qty,
                    "invoice_qty": inv_qty,
                    "diff": pl_qty - inv_qty,
                    "cost_impact": round((pl_qty - inv_qty) * inv_price, 2),
                })
        # Build Slack message
        blocks = [
            {"type": "header", "text": {"type": "plain_text", "text": "📋 Invoice vs Packing List Check", "emoji": True}},
            {"type": "context", "elements": [{"type": "mrkdwn", "text": f"*Files:* {len(packing_files)} packing list(s) + 1 invoice  |  *SKUs checked:* {len(all_skus)}"}]},
            {"type": "divider"},
        ]
        if qty_mismatches:
            lines = [f"⚠️ *Quantity Mismatches ({len(qty_mismatches)}):*"]
            for m in qty_mismatches:
                lines.append(f"• `{m['sku']}` — Packing: *{m['packing_qty']}* vs Invoice: *{m['invoice_qty']}* (diff: {m['diff']:+d}, ${m['cost_impact']:+.2f})")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
        else:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "✅ *All quantities match between packing list and invoice*"}})
        if only_in_packing:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"📦 *In packing list but not in invoice:*\n{', '.join(only_in_packing)}"}})
        if only_in_invoice:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"📄 *In invoice but not in packing list:*\n{', '.join(only_in_invoice)}"}})
        blocks.append({"type": "divider"})
        # Calculate cost breakdown
        overshipments = sorted([m for m in qty_mismatches if m["cost_impact"] > 0], key=lambda x: x["cost_impact"], reverse=True)
        undershipments = sorted([m for m in qty_mismatches if m["cost_impact"] < 0], key=lambda x: x["cost_impact"])
        overshipment_cost = sum(m["cost_impact"] for m in overshipments)
        undershipment_cost = sum(m["cost_impact"] for m in undershipments)
        invoice_only_items = [(sku, inv) for sku, inv in invoice_data.items() if sku not in packing_totals and inv["qty"] > 0]
        invoice_only_cost = sum(inv["line_total"] for _, inv in invoice_only_items)
        cost_diff = round(total_expected_cost - total_invoice_cost, 2)
        cost_status = "✅" if abs(cost_diff) < 0.50 else "⚠️"
        summary_lines = [
            f"*Cost Summary:*",
            f"• Invoice product total: *${total_invoice_cost:,.2f}*",
            f"• Expected cost from packing list: *${total_expected_cost:,.2f}*",
            f"• Difference: {cost_status} *${cost_diff:+,.2f}*",
        ]
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(summary_lines)}})
        if undershipments:
            lines = [f"📉 *Overcharged — invoiced more than shipped (${abs(undershipment_cost):,.2f}):*"]
            for m in undershipments:
                lines.append(f"• `{m['sku']}` — shipped *{m['packing_qty']}* but invoiced *{m['invoice_qty']}* ({m['diff']:+d} units = *${m['cost_impact']:+.2f}*)")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}})
        if invoice_only_items:
            lines = [f"📄 *Invoiced but nothing shipped (${invoice_only_cost:,.2f}):*"]
            for sku, inv in invoice_only_items:
                lines.append(f"• `{inv['sku_raw']}` — *{inv['qty']}* units × ${inv['unit_price']:.2f} = *${inv['line_total']:.2f}*")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}})
        if overshipments:
            lines = [f"📈 *Extra received — shipped more than invoiced (${overshipment_cost:,.2f}):*"]
            for m in overshipments:
                lines.append(f"• `{m['sku']}` — shipped *{m['packing_qty']}* but invoiced *{m['invoice_qty']}* ({m['diff']:+d} units = *${m['cost_impact']:+.2f}*)")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}})
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": f"✅ {len(qty_matches)} SKUs matched  |  ⚠️ {len(qty_mismatches)} mismatches  |  📦 {len(only_in_packing)} only in packing  |  📄 {len(only_in_invoice)} only in invoice"}]})
        slack_api("chat.postMessage", channel=channel, blocks=blocks, text="Invoice vs Packing List Check")
    except Exception as e:
        log.error(f"Invoice check failed: {e}", exc_info=True)
        slack_api("chat.postMessage", channel=channel, text=f"❌ Invoice check failed: {e}")


_pending_files = {}  # channel_id -> {"files": [(url, name)], "timer": Timer}
_pending_lock = threading.Lock()


@app.route("/slack/events", methods=["POST"])
def slack_events():
    data = request.json
    # URL verification challenge
    if data.get("type") == "url_verification":
        return jsonify({"challenge": data["challenge"]})
    # Event callback
    if data.get("type") == "event_callback":
        event = data.get("event", {})
        event_id = data.get("event_id", "")
        # Deduplicate
        if event_id in _processed_events:
            return jsonify({"ok": True})
        _processed_events.add(event_id)
        if len(_processed_events) > 1000:
            _processed_events.clear()
        # Handle file_shared events
        if event.get("type") == "file_shared":
            file_id = event.get("file_id")
            channel_id = event.get("channel_id", "")
            file_info = slack_api("files.info", file=file_id)
            if not file_info.get("ok"):
                return jsonify({"ok": True})
            f = file_info.get("file", {})
            filename = f.get("name", "")
            url = f.get("url_private", "")
            if not filename.lower().endswith((".xlsx", ".xls")):
                return jsonify({"ok": True})
            log.info(f"Excel file uploaded: {filename} in channel {channel_id}")
            # Collect files with debounce — wait 5 seconds after last upload
            with _pending_lock:
                if channel_id not in _pending_files:
                    _pending_files[channel_id] = {"files": [], "timer": None}
                _pending_files[channel_id]["files"].append((url, filename))
                # Cancel previous timer and start new one
                if _pending_files[channel_id]["timer"]:
                    _pending_files[channel_id]["timer"].cancel()
                timer = threading.Timer(5.0, process_pending_files, args=(channel_id,))
                _pending_files[channel_id]["timer"] = timer
                timer.start()
    return jsonify({"ok": True})


_last_invoice_check = {}


def run_invoice_vs_shopify_check(channel: str, file_url: str, filename: str):
    """Compare invoice unit prices against current US Shopify costs."""
    try:
        from openpyxl import load_workbook
        log.info(f"Downloading invoice for Shopify comparison: {filename}...")
        content = download_slack_file(file_url)
        wb = load_workbook(io.BytesIO(content), data_only=True)
        invoice_data = parse_invoice(wb)
        log.info(f"Parsed invoice: {len(invoice_data)} SKUs")
        if not invoice_data:
            slack_api("chat.postMessage", channel=channel, text="❌ Could not parse any SKUs from the invoice.")
            return
        us_costs = fetch_us_store_costs()
        if not us_costs:
            slack_api("chat.postMessage", channel=channel, text="❌ Could not fetch US store costs.")
            return
        matches = []
        mismatches = []
        not_in_shopify = []
        total_invoice_value = 0.0
        total_shopify_value = 0.0
        for norm_sku, inv in invoice_data.items():
            invoice_price = inv["unit_price"]
            qty = inv.get("qty", 0)
            if invoice_price == 0:
                continue
            shopify_cost = us_costs.get(norm_sku)
            if shopify_cost is None:
                not_in_shopify.append({
                    "sku": inv["sku_raw"],
                    "invoice_price": invoice_price,
                    "qty": qty,
                })
                continue
            diff = round(invoice_price - shopify_cost, 2)
            pct_diff = round((diff / shopify_cost) * 100, 1) if shopify_cost else 0
            total_invoice_value += invoice_price * qty
            total_shopify_value += shopify_cost * qty
            entry = {
                "sku": inv["sku_raw"],
                "name": inv.get("name", ""),
                "qty": qty,
                "invoice_price": invoice_price,
                "shopify_cost": shopify_cost,
                "diff": diff,
                "diff_pct": pct_diff,
                "line_impact": round(diff * qty, 2),
            }
            if abs(diff) <= TOLERANCE_USD or abs(pct_diff) <= TOLERANCE_PCT:
                matches.append(entry)
            else:
                mismatches.append(entry)
        mismatches.sort(key=lambda x: abs(x["line_impact"]), reverse=True)
        blocks = [
            {"type": "header", "text": {"type": "plain_text", "text": "📄 Invoice vs Shopify Cost Check", "emoji": True}},
            {"type": "context", "elements": [{"type": "mrkdwn", "text": f"*Invoice:* {filename}  |  *Compared:* {len(invoice_data)} SKUs  |  *Tolerance:* ${TOLERANCE_USD} / {TOLERANCE_PCT}%"}]},
            {"type": "divider"},
        ]
        if mismatches:
            overcharges = [m for m in mismatches if m["diff"] > 0]
            undercharges = [m for m in mismatches if m["diff"] < 0]
            over_impact = sum(m["line_impact"] for m in overcharges)
            under_impact = sum(m["line_impact"] for m in undercharges)
            lines = [f"⚠️ *Mismatches ({len(mismatches)}):*"]
            for m in mismatches:
                direction = "📈" if m["diff"] > 0 else "📉"
                lines.append(f"{direction} `{m['sku']}` — Invoice: *${m['invoice_price']:.2f}* vs Shopify: *${m['shopify_cost']:.2f}* ({m['diff_pct']:+.1f}%) — qty {m['qty']} = ${m['line_impact']:+.2f}")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
            summary_lines = []
            if overcharges:
                summary_lines.append(f"📈 *Invoice higher than Shopify cost:* ${over_impact:+,.2f} across {len(overcharges)} SKUs (supplier may have raised prices)")
            if undercharges:
                summary_lines.append(f"📉 *Invoice lower than Shopify cost:* ${under_impact:+,.2f} across {len(undercharges)} SKUs (Shopify cost may be stale)")
            if summary_lines:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(summary_lines)}})
        else:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "✅ *All invoice prices match Shopify costs within tolerance*"}})
        if not_in_shopify:
            lines = [f"📄 *On invoice but not in US Shopify ({len(not_in_shopify)}):*"]
            for x in not_in_shopify[:30]:
                lines.append(f"• `{x['sku']}` — ${x['invoice_price']:.2f} (qty {x['qty']})")
            if len(not_in_shopify) > 30:
                lines.append(f"_...and {len(not_in_shopify) - 30} more_")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}})
        blocks.append({"type": "divider"})
        total_diff = round(total_invoice_value - total_shopify_value, 2)
        blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": f"*Total value at invoice qty:*\n• At invoice prices: *${total_invoice_value:,.2f}*\n• At Shopify costs: *${total_shopify_value:,.2f}*\n• Difference: *${total_diff:+,.2f}*"}})
        blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": f"✅ {len(matches)} matches  |  ⚠️ {len(mismatches)} mismatches  |  📄 {len(not_in_shopify)} not in Shopify"}]})
        # Cache invoice data for /cogs-update us
        _last_invoice_check[channel] = {
            "filename": filename,
            "timestamp": datetime.utcnow(),
            "invoice_data": invoice_data,
            "mismatch_norm_skus": {normalize_sku(m["sku"]) for m in mismatches},
        }
        if mismatches:
            blocks.append({"type": "context", "elements": [{"type": "mrkdwn", "text": f"💡 Run `/cogs-update us` to update US Shopify costs to invoice prices for the {len(mismatches)} mismatched SKUs"}]})
        slack_api("chat.postMessage", channel=channel, blocks=blocks, text="Invoice vs Shopify Cost Check")
    except Exception as e:
        log.error(f"Invoice vs Shopify check failed: {e}", exc_info=True)
        slack_api("chat.postMessage", channel=channel, text=f"❌ Invoice vs Shopify check failed: {e}")


def process_pending_files(channel_id: str):
    with _pending_lock:
        pending = _pending_files.pop(channel_id, None)
    if not pending:
        return
    files = pending["files"]
    log.info(f"Processing {len(files)} files for channel {channel_id}")
    # Single invoice file → compare against US Shopify costs
    if len(files) == 1:
        url, filename = files[0]
        if classify_file(filename) == "invoice":
            run_invoice_vs_shopify_check(channel_id, url, filename)
            return
        else:
            slack_api("chat.postMessage", channel=channel_id, text=f"⚠️ Single file uploaded but not identified as invoice (filename should contain 'INV').")
            return
    if len(files) < 3:
        slack_api("chat.postMessage", channel=channel_id, text=f"⚠️ Received {len(files)} file(s). Upload 1 invoice for cost check, or 3 files (2 packing lists + 1 invoice) for full shipment verification.")
        return
    run_invoice_check(channel_id, files)


DAILY_CHECK_HOUR = int(os.environ.get("DAILY_CHECK_HOUR", "0"))
DAILY_CHECK_TZ_OFFSET = int(os.environ.get("DAILY_CHECK_TZ_OFFSET", "10"))


def fetch_orders_for_range(domain: str, token: str, start_date_str: str, end_date_str: str, tz_offset_hours: int = 10) -> list:
    """Fetch all orders created in [start_date, end_date] inclusive (YYYY-MM-DD) in local TZ."""
    from datetime import datetime as dt_cls
    start_day = dt_cls.strptime(start_date_str, "%Y-%m-%d")
    end_day = dt_cls.strptime(end_date_str, "%Y-%m-%d")
    start_utc = start_day - timedelta(hours=tz_offset_hours)
    end_utc = end_day + timedelta(days=1) - timedelta(hours=tz_offset_hours)
    created_at_min = start_utc.strftime("%Y-%m-%dT%H:%M:%S-00:00")
    created_at_max = end_utc.strftime("%Y-%m-%dT%H:%M:%S-00:00")
    orders = []
    params = {
        "limit": 250,
        "status": "any",
        "financial_status": "paid,partially_paid,partially_refunded",
        "created_at_min": created_at_min,
        "created_at_max": created_at_max,
        "fields": "id,name,created_at,line_items,financial_status,total_price,currency",
    }
    endpoint = f"https://{domain}/admin/api/{SHOPIFY_API_VERSION}/orders.json"
    headers = {"X-Shopify-Access-Token": token}
    url = endpoint
    page = 0
    while url:
        resp = requests.get(url, headers=headers, params=params, timeout=30)
        resp.raise_for_status()
        data = resp.json()
        orders.extend(data.get("orders", []))
        page += 1
        if page % 5 == 0:
            log.info(f"Fetched {len(orders)} orders so far (page {page})...")
        params = {}
        link = resp.headers.get("Link", "")
        url = None
        if 'rel="next"' in link:
            for part in link.split(","):
                if 'rel="next"' in part:
                    url = part.split("<")[1].split(">")[0]
                    break
    return orders


def fetch_orders_for_date(domain: str, token: str, date_str: str, tz_offset_hours: int = 10) -> list:
    return fetch_orders_for_range(domain, token, date_str, date_str, tz_offset_hours)


def aggregate_sales_detailed(orders: list) -> dict:
    """Aggregate line items by normalized SKU, separating free ($0) from paid.
    Returns {normalized_sku: {sku_raw, title, paid_qty, free_qty, total_qty, revenue, order_ids}}."""
    totals = {}
    for order in orders:
        for li in order.get("line_items", []):
            sku = li.get("sku", "")
            if not sku:
                continue
            qty = li.get("quantity", 0) or 0
            price = float(li.get("price", 0) or 0)
            norm = normalize_sku(sku)
            if norm not in totals:
                totals[norm] = {
                    "sku_raw": sku,
                    "title": li.get("title", ""),
                    "paid_qty": 0,
                    "free_qty": 0,
                    "total_qty": 0,
                    "revenue": 0.0,
                    "order_ids": set(),
                    "product_id": li.get("product_id"),
                }
            if price == 0:
                totals[norm]["free_qty"] += qty
            else:
                totals[norm]["paid_qty"] += qty
                totals[norm]["revenue"] += price * qty
            totals[norm]["total_qty"] += qty
            totals[norm]["order_ids"].add(order["id"])
    return totals


def aggregate_sales_by_sku(orders: list) -> dict:
    """Aggregate line item quantities by normalized SKU.
    Returns {normalized_sku: {sku_raw, qty, orders, revenue}}."""
    totals = {}
    for order in orders:
        for li in order.get("line_items", []):
            sku = li.get("sku", "")
            if not sku:
                continue
            qty = li.get("quantity", 0) or 0
            price = float(li.get("price", 0) or 0)
            norm = normalize_sku(sku)
            if norm not in totals:
                totals[norm] = {"sku_raw": sku, "qty": 0, "orders": set(), "revenue": 0.0, "product_title": li.get("title", "")}
            totals[norm]["qty"] += qty
            totals[norm]["orders"].add(order["id"])
            totals[norm]["revenue"] += price * qty
    for norm in totals:
        totals[norm]["orders"] = len(totals[norm]["orders"])
    return totals


def run_sales_report(response_url: str = None, channel_id: str = None, market_filter: str = None, date_str: str = None, start_date: str = None, end_date: str = None):
    try:
        if start_date and end_date:
            label_date = f"{start_date} → {end_date}"
            fetch_start, fetch_end = start_date, end_date
        elif date_str:
            label_date = date_str
            fetch_start, fetch_end = date_str, date_str
        else:
            local_now = datetime.utcnow() + timedelta(hours=DAILY_CHECK_TZ_OFFSET)
            yesterday = local_now - timedelta(days=1)
            fetch_start = fetch_end = yesterday.strftime("%Y-%m-%d")
            label_date = fetch_start
        stores = get_stores()
        if not stores:
            msg = "❌ No Shopify stores configured."
            if response_url:
                requests.post(response_url, json={"response_type": "ephemeral", "text": msg})
            return
        per_store = {}
        combined = {}
        total_orders = 0
        total_free_orders = set()
        for market, cfg in stores.items():
            if market_filter and market != market_filter.lower():
                continue
            try:
                log.info(f"[{market.upper()}] Fetching orders for {fetch_start}..{fetch_end}...")
                orders = fetch_orders_for_range(cfg["domain"], cfg["token"], fetch_start, fetch_end, DAILY_CHECK_TZ_OFFSET)
                log.info(f"[{market.upper()}] Found {len(orders)} orders")
                totals = aggregate_sales_detailed(orders)
                # Count orders that had at least one free pick
                for order in orders:
                    for li in order.get("line_items", []):
                        if float(li.get("price", 0) or 0) == 0 and li.get("sku"):
                            total_free_orders.add(order["id"])
                            break
                per_store[market] = {"orders_count": len(orders), "sku_totals": totals, "currency": cfg["currency"]}
                total_orders += len(orders)
                for norm, entry in totals.items():
                    if norm not in combined:
                        combined[norm] = {
                            "sku_raw": entry["sku_raw"],
                            "title": entry["title"],
                            "paid_qty": 0,
                            "free_qty": 0,
                            "total_qty": 0,
                            "by_store": {},
                        }
                    combined[norm]["paid_qty"] += entry["paid_qty"]
                    combined[norm]["free_qty"] += entry["free_qty"]
                    combined[norm]["total_qty"] += entry["total_qty"]
                    combined[norm]["by_store"][market] = entry["total_qty"]
            except Exception as e:
                log.error(f"[{market.upper()}] Sales fetch failed: {e}")
                per_store[market] = {"error": str(e)}
        # Build Slack message
        blocks = [
            {"type": "header", "text": {"type": "plain_text", "text": f"📊 Sales Report — {label_date}", "emoji": True}},
            {"type": "context", "elements": [{"type": "mrkdwn", "text": f"*Range:* {label_date} (local TZ +{DAILY_CHECK_TZ_OFFSET}h)  |  *Orders:* {total_orders}  |  *With free pick:* {len(total_free_orders)}  |  *Unique SKUs:* {len(combined)}"}]},
            {"type": "divider"},
        ]
        store_lines = []
        for market, data in per_store.items():
            if "error" in data:
                store_lines.append(f"❌ *{market.upper()}*: {data['error']}")
            else:
                store_lines.append(f"*{market.upper()}*: {data['orders_count']} orders, {len(data['sku_totals'])} SKUs sold")
        if store_lines:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(store_lines)}})
            blocks.append({"type": "divider"})
        # Top paid SKUs
        paid_sorted = sorted([(n, e) for n, e in combined.items() if e["paid_qty"] > 0], key=lambda x: x[1]["paid_qty"], reverse=True)
        if paid_sorted:
            lines = [f"*Top SKUs (paid units, top 20):*"]
            for norm, entry in paid_sorted[:20]:
                title = entry["title"][:50] if entry["title"] else ""
                lines.append(f"`{entry['sku_raw']}` — *{entry['paid_qty']}* paid _{title}_")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}})
        # Top free SKUs
        free_sorted = sorted([(n, e) for n, e in combined.items() if e["free_qty"] > 0], key=lambda x: x[1]["free_qty"], reverse=True)
        if free_sorted:
            lines = [f"*Top SKUs (free picks, top 20):*"]
            for norm, entry in free_sorted[:20]:
                title = entry["title"][:50] if entry["title"] else ""
                lines.append(f"`{entry['sku_raw']}` — *{entry['free_qty']}* free _{title}_")
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(lines)}})
        # Full table
        sorted_skus = sorted(combined.items(), key=lambda x: x[1]["total_qty"], reverse=True)
        if sorted_skus:
            markets_list = sorted([m for m in per_store.keys() if "error" not in per_store[m]])
            lines = [f"*All SKUs — total | paid | free | by store ({', '.join(m.upper() for m in markets_list)}):*"]
            for norm, entry in sorted_skus:
                per_market = " | ".join(str(entry["by_store"].get(m, 0)) for m in markets_list)
                lines.append(f"`{entry['sku_raw']}` — *{entry['total_qty']}* | {entry['paid_qty']}p | {entry['free_qty']}f | {per_market}")
            chunk = []
            chunk_len = 0
            for line in lines:
                if chunk_len + len(line) + 1 > 2900:
                    blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
                    chunk = []
                    chunk_len = 0
                chunk.append(line)
                chunk_len += len(line) + 1
            if chunk:
                blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "\n".join(chunk)}})
        else:
            blocks.append({"type": "section", "text": {"type": "mrkdwn", "text": "_No sales for this range._"}})
        message = {"blocks": blocks, "response_type": "in_channel"}
        if response_url:
            requests.post(response_url, json=message, timeout=10)
        elif channel_id and SLACK_BOT_TOKEN:
            slack_api("chat.postMessage", channel=channel_id, blocks=blocks, text=f"Sales Report {label_date}")
    except Exception as e:
        log.error(f"Sales report failed: {e}", exc_info=True)
        if response_url:
            try:
                requests.post(response_url, json={"response_type": "ephemeral", "text": f"❌ Sales report failed: {e}"})
            except Exception:
                pass


@app.route("/slack/sales", methods=["POST"])
def slack_sales():
    response_url = request.form.get("response_url")
    text = request.form.get("text", "").strip().lower()
    parts = text.split()
    stores = get_stores()
    market_filter = "us"
    date_str = None
    start_date = None
    end_date = None
    days_back = None
    for p in parts:
        if p == "all":
            market_filter = None
        elif p in stores:
            market_filter = p
        elif re.match(r'^\d{4}-\d{2}-\d{2}$', p):
            if start_date is None:
                start_date = p
            else:
                end_date = p
        elif re.match(r'^\d+$', p):
            days_back = int(p)
    if days_back and not start_date:
        local_now = datetime.utcnow() + timedelta(hours=DAILY_CHECK_TZ_OFFSET)
        yesterday = local_now - timedelta(days=1)
        end_date = yesterday.strftime("%Y-%m-%d")
        start_date = (yesterday - timedelta(days=days_back - 1)).strftime("%Y-%m-%d")
    if start_date and not end_date:
        date_str = start_date
        start_date = None
    thread = threading.Thread(target=run_sales_report, args=(response_url, None, market_filter, date_str, start_date, end_date), daemon=True)
    thread.start()
    scope = f"*{market_filter.upper()}*" if market_filter else "*all stores*"
    if start_date and end_date:
        label = f" for {start_date}..{end_date}"
    elif date_str:
        label = f" for {date_str}"
    else:
        label = " (yesterday)"
    return jsonify({"response_type": "ephemeral", "text": f"⏳ Fetching sales{label} for {scope}..."})


def scheduled_daily_check():
    """Run daily COGS check at configured hour in configured timezone."""
    while True:
        import time
        now_utc = datetime.utcnow()
        now_local = now_utc + timedelta(hours=DAILY_CHECK_TZ_OFFSET)
        target = now_local.replace(hour=DAILY_CHECK_HOUR, minute=0, second=0, microsecond=0)
        if now_local >= target:
            target += timedelta(days=1)
        wait_seconds = (target - now_local).total_seconds()
        log.info(f"Next daily COGS check at {target} (local TZ offset +{DAILY_CHECK_TZ_OFFSET}h), waiting {wait_seconds/3600:.1f}h")
        time.sleep(wait_seconds)
        if SLACK_CHANNEL_ID and SLACK_BOT_TOKEN:
            log.info("Running scheduled daily US sales report...")
            try:
                run_sales_report(channel_id=SLACK_CHANNEL_ID, market_filter="us")
            except Exception as e:
                log.error(f"Scheduled sales report failed: {e}")
        else:
            log.warning("Skipping scheduled check: SLACK_CHANNEL_ID or SLACK_BOT_TOKEN not set")


# Start scheduler thread when app loads (gunicorn compatible)
_scheduler_thread = threading.Thread(target=scheduled_daily_check, daemon=True)
_scheduler_thread.start()


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 3000))
    log.info(f"Starting COGS Checker on port {port}")
    log.info(f"Loaded {len(SUPPLIER_PRICES)} SKUs from supplier price list")
    app.run(host="0.0.0.0", port=port)
