"""Product images for Shopify: find by item code, check, review, publish by address.

Photos are never stored in ISOFT ERP. To check one, its bytes are read into
memory (size, picture fingerprint) and dropped; Shopify is given the photo's
web address and downloads and hosts it itself. What stays here is a record per
photo (Shopify Product Image) and an append-only history (Shopify Image Event):
where it came from, how it was checked, who approved it, what Shopify did.

Statuses: Found -> Checked (waits for review) -> Approved -> Publishing -> Live,
plus Failed, Rejected and Removed. A rejected address is never proposed again
for that product, and a photo is never sent to Shopify twice.

Brand sources (Shopify Image Source) map an item code to the brand's photo
addresses, e.g. Puma 78481521 = style 784815, colour 21.
"""

import hashlib
import io
import json
import re
import time

import frappe
import requests
from frappe import _
from frappe.utils import add_to_date, cint, cstr, flt, get_datetime, get_first_day, now, now_datetime, nowdate, strip_html

from ecommerce_integrations.shopify.constants import MODULE_NAME, SETTING_DOCTYPE

IMAGE = "Shopify Product Image"
EVENT = "Shopify Image Event"
SOURCE = "Shopify Image Source"
REVIEW_ROLE = "Shopify Image Reviewer"

SIZE = 2000  # pixels asked from the brand server for Shopify
THUMB = 512  # pixels for the review grid (browser) and the AI check (read into memory)
MAX_BYTES = 15 * 1024 * 1024
ACTIVE = ("Checked", "Approved", "Publishing", "Live")
SOURCE_PAUSE_AFTER = 5  # failures in a row
SOURCE_PAUSE_MINUTES = 60
MAX_PUBLISH_ATTEMPTS = 3
RETRY_CODES = {"IMAGE_DOWNLOAD_FAILURE", "GENERIC_FILE_DOWNLOAD_FAILURE", "MEDIA_TIMEOUT_ERROR", "UNKNOWN"}
NOT_FOUND_RECHECK_DAYS = 7
USER_AGENT = "ISOFT-ERP product image check"


class NothingToDo(Exception):
	"""Nothing to find, check or publish for this one (no photo, no source, trial mode...)."""


class SourceUnavailable(Exception):
	"""A brand image server isn't answering; it is paused after repeated failures."""


class ShopWideError(Exception):
	"""Shopify itself is failing (rate limit, outage, access): stop the run."""


class AIStop(Exception):
	"""The AI check can't go on (no key, key refused, budget reached, quota):
	photos stay To review for a person."""


class AIStopped(ShopWideError):
	"""A Catalogue job stops because the AI check can't go on."""


class ImageFailed(Exception):
	"""Shopify refused or couldn't process this photo; the record says why."""


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------


def _setting():
	return frappe.get_cached_doc(SETTING_DOCTYPE)


def is_enabled(setting=None) -> bool:
	return bool(cint((setting or _setting()).get("enable_product_images")))


def trial_mode(setting=None) -> bool:
	return bool(cint((setting or _setting()).get("image_trial_mode")))


def photos_per_product(setting=None) -> int:
	return max(1, min(4, cint((setting or _setting()).get("images_per_product")) or 4))


def min_size(setting=None) -> int:
	return cint((setting or _setting()).get("image_min_size")) or 800


def ai_key(setting=None) -> str:
	from frappe.utils.password import get_decrypted_password

	if not (setting or _setting()).get("openai_api_key"):
		return ""
	return get_decrypted_password(SETTING_DOCTYPE, SETTING_DOCTYPE, "openai_api_key", raise_exception=False) or ""


def ai_enabled(setting=None) -> bool:
	return bool((setting or _setting()).get("openai_api_key"))


def ai_model(setting=None) -> str:
	return cstr((setting or _setting()).get("image_ai_model")).strip() or "gpt-5.6-luna"


def ai_min_show(setting=None) -> float:
	"""Photos the AI scores below this match are rejected without a person."""
	value = (setting or _setting()).get("image_ai_min_show")
	return min(max(flt(value), 0), 100) / 100.0


def match_score(verdict) -> float:
	"""One number for how well a photo fits the product, 0 to 1. The AI gives a
	verdict and how sure it is of it; "wrong product, 99% sure" is a 1% match."""
	confidence = min(max(flt(verdict.get("confidence")), 0), 1)
	if not verdict.get("shows_a_product") or verdict.get("same_product") == "no" or verdict.get("colour_matches") == "no":
		score = 1 - confidence
	elif verdict.get("same_product") == "unsure":
		score = min(confidence, 0.5)
	else:
		score = confidence
	if not verdict.get("good_quality", True):
		score = min(score, 0.6)  # the right product, but not a photo to sell with
	return round(score, 2)


def ai_min_confidence(setting=None) -> float:
	value = flt((setting or _setting()).get("image_ai_min_confidence")) or 85
	return min(max(value, 50), 100) / 100.0


# ---------------------------------------------------------------------------
# Setup
# ---------------------------------------------------------------------------

DEFAULT_SOURCES = [
	{
		"brand": "Puma",
		"code_pattern": r"^(?P<style>\d{6})(?P<color>\d{2})$",
		"url_template": "https://images.puma.com/image/upload/f_jpg,q_auto,b_rgb:fafafa,w_{size},h_{size}/global/{style}/{color}/{view}fnd/PNA/fmt/png",
		"views": "main=\nside=sv01/\nmodel=mod01/\nback=bv/",
		"max_size": 2000,
		"notes": "Item code = 6-digit style + 2-digit colour (78481521). An unknown code answers 404 (with a 'Picture coming soon' image). Codes 999999xx and 12345601 are junk test pictures in Puma's library.",
	},
	{
		"brand": "Tommy",
		"code_pattern": r"^(?P<style>[A-Z0-9]{10})(?P<color>[A-Z0-9]{3})$",
		"url_template": "https://tommy-europe.scene7.com/is/image/TommyEurope/{style}_{color}_{view}?wid={size}&fmt=jpg&qlt=90",
		"views": "main=main\nalternate 1=alternate1\nalternate 2=alternate2\ndetail=detail",
		"max_size": 2000,
		"notes": "Item code = 10-character style + 3-character colour (UM0UM033790WG). An unknown code answers 403.",
	},
	{
		"brand": "CK",
		"code_pattern": r"^(?P<style>[A-Z0-9]{10})(?P<color>[A-Z0-9]{3})$",
		"url_template": "https://calvinklein-eu.scene7.com/is/image/CalvinKleinEU/{style}_{color}_{view}?wid={size}&fmt=jpg&qlt=90",
		"views": "main=main\nalternate 1=alternate1\nalternate 2=alternate2\ndetail=detail",
		"max_size": 1500,
		"notes": "Calvin Klein. Item code = 10-character style + 3-character colour. Only the EU image server answers, at most 1500 px (bigger answers 403).",
	},
]


def ensure_setup(sources=True) -> None:
	"""Reviewer role, and the known brand image sources (only if missing:
	changes made in the ERP are kept)."""
	if not frappe.db.exists("Role", REVIEW_ROLE):
		frappe.get_doc({"doctype": "Role", "role_name": REVIEW_ROLE, "desk_access": 1}).insert(ignore_permissions=True)
	if not sources or not frappe.db.table_exists(SOURCE):
		return
	for row in DEFAULT_SOURCES:
		if not frappe.db.exists(SOURCE, row["brand"]):
			frappe.get_doc(dict(row, doctype=SOURCE, enabled=1)).insert(ignore_permissions=True)
			continue
		# early copies (dev only): pattern mangled by the HTML filter, a probe
		# code that is a real (junk) Puma picture, no size limit
		saved = frappe.db.get_value(SOURCE, row["brand"], ["code_pattern", "placeholder_probe_code", "max_size"], as_dict=1)
		fixes = {}
		if "&lt;" in cstr(saved.code_pattern):
			fixes["code_pattern"] = row["code_pattern"]
		if saved.placeholder_probe_code == "99999999":
			fixes["placeholder_probe_code"] = None
		if not cint(saved.max_size) or cint(saved.max_size) > row["max_size"]:
			fixes["max_size"] = row["max_size"]  # never above what the server gives
		if fixes:
			frappe.db.set_value(SOURCE, row["brand"], fixes, update_modified=False)


# ---------------------------------------------------------------------------
# Audit
# ---------------------------------------------------------------------------


def log_event(event, product=None, image=None, details=None, cost=0, actor_type=None) -> None:
	"""Append to the history. A job started by a person records that person."""
	started_by = frappe.flags.shopify_image_actor
	user = started_by or frappe.session.user
	if not actor_type:
		# a click in the browser is a person, even as Administrator; schedules
		# and background tasks are jobs (recording who started them, if anyone)
		in_browser = bool(getattr(frappe.local, "request", None))
		actor_type = "Person" if not started_by and (in_browser or user not in ("Administrator", "Guest")) else "Job"
	if details is not None and not isinstance(details, str):
		details = json.dumps(details, default=str, ensure_ascii=False)
	frappe.get_doc(
		{
			"doctype": EVENT,
			"at": now(),
			"event": event,
			"product": product,
			"image": image,
			"actor": user,
			"actor_type": actor_type,
			"details": details,
			"cost": cost or 0,
		}
	).insert(ignore_permissions=True)


def _set(rec, **values) -> None:
	for key, value in values.items():
		rec.set(key, value)
	rec.flags.ignore_permissions = True
	rec.save()


# ---------------------------------------------------------------------------
# Brand sources
# ---------------------------------------------------------------------------


def _sources() -> dict:
	return {
		cstr(s.brand).strip().lower(): s
		for s in frappe.get_all(
			SOURCE,
			filters={"enabled": 1},
			fields=["name", "brand", "code_pattern", "url_template", "max_size", "views", "placeholder_probe_code", "paused_until", "failures_in_a_row"],
		)
	}


def views_of(source) -> list:
	"""[(view name, value in the address)], main photo first."""
	views = []
	for line in cstr(source.views).splitlines():
		if line.strip():
			name, _sep, token = line.strip().partition("=")
			views.append((name.strip(), token.strip()))
	return views


def match_source(item):
	"""(source, {"style", "color"}) for the item, or (None, reason)."""
	source = _sources().get(cstr(item.brand).strip().lower())
	if not source:
		return None, _("No image source for brand {0}").format(item.brand or _("(none)"))
	found = re.match(source.code_pattern, cstr(item.name))
	if not found:
		return None, _("Item code doesn't follow the {0} pattern").format(source.brand)
	return source, found.groupdict()


def build_url(source, codes, token, size=SIZE) -> str:
	size = min(size, cint(source.get("max_size")) or SIZE)
	return source.url_template.format(style=codes.get("style", ""), color=codes.get("color", ""), view=token, size=size)


def _url_hash(url) -> str:
	return hashlib.sha1(url.encode()).hexdigest()


def _check_source(source) -> None:
	if source.paused_until and get_datetime(source.paused_until) > now_datetime():
		raise SourceUnavailable(
			_("{0}'s image server isn't answering; paused until {1}").format(
				source.brand, get_datetime(source.paused_until).strftime("%H:%M")
			)
		)


def _source_failed(source, error) -> None:
	failures = cint(frappe.db.get_value(SOURCE, source.name, "failures_in_a_row")) + 1
	values = {"failures_in_a_row": failures}
	if failures >= SOURCE_PAUSE_AFTER:
		values["paused_until"] = add_to_date(now_datetime(), minutes=SOURCE_PAUSE_MINUTES)
		log_event("source_paused", details={"source": source.name, "error": cstr(error)[:300], "until": values["paused_until"]})
	frappe.db.set_value(SOURCE, source.name, values, update_modified=False)


def _source_ok(source) -> None:
	if cint(source.failures_in_a_row):
		frappe.db.set_value(SOURCE, source.name, {"failures_in_a_row": 0, "paused_until": None}, update_modified=False)
		source.failures_in_a_row = 0


# ---------------------------------------------------------------------------
# Reading and checking a photo (memory only)
# ---------------------------------------------------------------------------


def fetch(url):
	"""(HTTP status, content type, bytes): the photo is read into memory only.
	Brand servers make a big size the first time it is asked for (Puma can take
	over 25 seconds), so a slow answer is waited for and tried once more."""
	try:
		return _fetch(url)
	except requests.Timeout:
		return _fetch(url)


def _fetch(url):
	with requests.get(url, stream=True, timeout=(5, 60), headers={"User-Agent": USER_AGENT}) as response:
		ctype = cstr(response.headers.get("content-type")).lower()
		if response.status_code != 200:
			return response.status_code, ctype, b""
		data = bytearray()
		for chunk in response.iter_content(65536):
			data += chunk
			if len(data) > MAX_BYTES:
				break
		return 200, ctype, bytes(data)


def _placeholder(source, token, size) -> str:
	"""Fingerprint of the stand-in picture the brand returns for unknown codes
	(Puma sends a beach sunset), for this view and size. Cached for a day."""
	if not source.placeholder_probe_code:
		return ""
	key = f"shopify_images:placeholder:{source.name}:{token}:{size}"
	cached = frappe.cache().get_value(key, expires=True)
	if cached is not None:
		return cached
	pattern = re.compile(source.code_pattern)
	codes = pattern.match(source.placeholder_probe_code)
	fingerprint = ""
	if codes:
		try:
			status, ctype, data = fetch(build_url(source, codes.groupdict(), token, size))
			if status == 200 and ctype.startswith("image/"):
				fingerprint = hashlib.md5(data).hexdigest()
		except requests.RequestException:
			return ""  # try again next time; don't cache a failure
	frappe.cache().set_value(key, fingerprint, expires_in_sec=86400)
	return fingerprint


def inspect(data, ctype, setting=None, placeholder="") -> dict:
	"""Technical check of a photo held in memory."""
	if not ctype.startswith("image/") or len(data) < 1024:
		return {"ok": False, "reason": _("Not an image")}
	fingerprint = hashlib.md5(data).hexdigest()
	if placeholder and fingerprint == placeholder:
		return {"ok": False, "placeholder": True, "reason": _("The brand's stand-in picture, not a product photo")}
	try:
		from PIL import Image

		width, height = Image.open(io.BytesIO(data)).size
	except Exception:
		return {"ok": False, "reason": _("Not a readable image"), "fingerprint": fingerprint}
	result = {"ok": True, "width": width, "height": height, "bytes": len(data), "fingerprint": fingerprint}
	smallest = min_size(setting)
	if min(width, height) < smallest:
		result.update(ok=False, reason=_("Too small: {0} × {1} px (at least {2})").format(width, height, smallest))
	return result


# ---------------------------------------------------------------------------
# Find
# ---------------------------------------------------------------------------


def shopify_product_id(product) -> str:
	# get_all, not get_value: v13's get_value reads ["is", "not set"] literally and finds nothing
	found = frappe.get_all(
		"Ecommerce Item",
		filters={"erpnext_item_code": product, "integration": MODULE_NAME, "variant_of": ["is", "not set"]},
		pluck="integration_item_code",
		limit=1,
	)
	return found[0] if found else None


def find_for_product(product, setting=None) -> str:
	"""Look the product's photos up on its brand's image server, check each one
	and record it. Raises NothingToDo / SourceUnavailable."""
	setting = setting or frappe.get_doc(SETTING_DOCTYPE)
	item = frappe.db.get_value("Item", product, ["name", "item_name", "brand", "variant_of"], as_dict=1)
	if not item:
		raise NothingToDo(_("Item {0} not found").format(product))
	if item.variant_of:  # photos belong to the product (one colour of a style)
		item = frappe.db.get_value("Item", item.variant_of, ["name", "item_name", "brand", "variant_of"], as_dict=1)

	source, codes = match_source(item)
	if not source:
		raise NothingToDo(codes)
	_check_source(source)

	known = set(frappe.get_all(IMAGE, filters={"product": item.name}, pluck="url_hash"))
	product_id = shopify_product_id(item.name)
	added, rejected, new_views = 0, 0, 0
	for index, (view, token) in enumerate(views_of(source)[: photos_per_product(setting)]):
		url = build_url(source, codes, token)
		if _url_hash(url) in known:
			continue  # looked at before (rejected ones are never proposed again)
		new_views += 1
		try:
			status, ctype, data = fetch(url)
		except requests.RequestException as e:
			_source_failed(source, e)
			raise SourceUnavailable(_("{0}'s image server didn't answer: {1}").format(source.brand, cstr(e)[:120]))
		if status >= 500:
			_source_failed(source, status)
			raise SourceUnavailable(_("{0}'s image server answered {1}").format(source.brand, status))
		_source_ok(source)

		check = inspect(data, ctype, setting, _placeholder(source, token, SIZE)) if status == 200 else None
		if status != 200 or check.get("placeholder"):
			if index == 0:
				log_event("not_found", product=item.name, details={"source": source.name, "address": url, "http": status})
				raise NothingToDo(_("No photo on {0}'s image server for this code").format(source.brand))
			continue  # this view doesn't exist for the product

		if check["ok"]:
			duplicate = frappe.db.get_value(
				IMAGE,
				{"fingerprint": check["fingerprint"], "product": ["!=", item.name], "status": ["not in", ["Rejected", "Removed"]]},
				"product",
			)
			if duplicate:
				check.update(ok=False, reason=_("Same photo as product {0}").format(duplicate))

		rec = frappe.get_doc(
			{
				"doctype": IMAGE,
				"product": item.name,
				"item_name": item.item_name,
				"status": "Checked" if check["ok"] else "Rejected",
				"view": view,
				"view_index": index,
				"source": source.name,
				"shopify_product_id": product_id,
				"source_url": url,
				"thumb_url": build_url(source, codes, token, THUMB),
				"url_hash": _url_hash(url),
				"width": check.get("width"),
				"height": check.get("height"),
				"bytes": check.get("bytes"),
				"fingerprint": check.get("fingerprint"),
				"check_result": _("Passed") if check["ok"] else check["reason"],
				"reject_reason": None if check["ok"] else check["reason"],
				"decided_by": None if check["ok"] else "Technical check",
				"decided_at": None if check["ok"] else now(),
			}
		)
		rec.insert(ignore_permissions=True)
		log_event("found", product=item.name, image=rec.name, details={"source": source.name, "view": view, "address": url})
		if check["ok"]:
			log_event("checked", product=item.name, image=rec.name, details={"width": rec.width, "height": rec.height})
			added += 1
		else:
			log_event("rejected", product=item.name, image=rec.name, details={"reason": check["reason"], "by": "Technical check"})
			rejected += 1

	if not new_views:
		raise NothingToDo(_("Already looked up"))
	if not added and not rejected:
		raise NothingToDo(_("No new photos"))
	note = _("{0} photos waiting for review").format(added)
	if rejected:
		note += " · " + _("{0} rejected by the technical check").format(rejected)
	return note


# ---------------------------------------------------------------------------
# Review
# ---------------------------------------------------------------------------


def approve(names) -> int:
	done = 0
	for name in names:
		rec = frappe.get_doc(IMAGE, name)
		if rec.status != "Checked":
			continue
		_set(rec, status="Approved", decided_by=frappe.session.user, decided_at=now(), next_try_at=None)
		log_event("approved", product=rec.product, image=rec.name)
		done += 1
	return done


def reject(names, reason) -> int:
	reason = cstr(reason).strip() or _("No reason given")
	done = 0
	for name in names:
		rec = frappe.get_doc(IMAGE, name)
		if rec.status not in ("Checked", "Approved", "Failed"):
			continue  # a live photo is removed, not rejected
		_set(rec, status="Rejected", decided_by=frappe.session.user, decided_at=now(), reject_reason=reason)
		log_event("rejected", product=rec.product, image=rec.name, details={"reason": reason})
		done += 1
	return done


def restore(names) -> int:
	"""Send rejected photos back to review (e.g. ones the AI turned down)."""
	done = 0
	for name in names:
		rec = frappe.get_doc(IMAGE, name)
		if rec.status != "Rejected":
			continue
		_set(rec, status="Checked", decided_by=None, decided_at=None, reject_reason=None)
		log_event("restored", product=rec.product, image=rec.name)
		done += 1
	return done


def retry(names) -> int:
	done = 0
	for name in names:
		rec = frappe.get_doc(IMAGE, name)
		if rec.status != "Failed":
			continue
		_set(rec, status="Approved", next_try_at=None, attempts=0, last_error=None)
		log_event("retry_requested", product=rec.product, image=rec.name)
		done += 1
	return done


# ---------------------------------------------------------------------------
# AI check (OpenAI): does each photo show this product, in this colour?
# ---------------------------------------------------------------------------

# USD per 1M tokens: input, output. Unknown models are priced as the dearest
# listed, so the budget errs on the safe side.
AI_PRICES = {
	"gpt-5.6-luna": (0.20, 1.20),
	"gpt-5.6-terra": (2.00, 12.00),
	"gpt-5.6-sol": (4.00, 20.00),
	"gpt-5.4-mini": (0.75, 4.50),
	"gpt-5.4-nano": (0.20, 1.25),
	"gpt-5-mini": (0.25, 2.00),
	"gpt-5-nano": (0.05, 0.40),
}

AI_INSTRUCTIONS = """You check product photos for an online shop before they are published.
The photos were taken from the brand's official image server by the product's style and colour code,
so they are usually right; your job is to catch the ones that are not:
- a stand-in picture ("picture coming soon", a logo, a blank or test image, an unrelated scene);
- another product (different type, e.g. a shoe for a T-shirt; different gender or age group, e.g. adult for kids);
- another colour than the product's colour;
- a photo too poor to sell with (cut off, mostly empty, heavy watermark).
Model shots, back views, side views and close-ups of the same product are fine.
Colour names in the ERP can be noisy or list several colours; judge against the main colour in the product name or
code when it is clear, and answer "unsure" for colour when you can't tell.
Answer for every photo, in order. confidence is how sure you are of your whole verdict for that photo (0 to 1).
reason: one short sentence a shop assistant understands, in English."""

AI_SCHEMA = {
	"type": "object",
	"additionalProperties": False,
	"required": ["photos"],
	"properties": {
		"photos": {
			"type": "array",
			"items": {
				"type": "object",
				"additionalProperties": False,
				"required": ["photo", "shows_a_product", "same_product", "colour_matches", "good_quality", "confidence", "reason"],
				"properties": {
					"photo": {"type": "integer"},
					"shows_a_product": {"type": "boolean"},
					"same_product": {"type": "string", "enum": ["yes", "no", "unsure"]},
					"colour_matches": {"type": "string", "enum": ["yes", "no", "unsure"]},
					"good_quality": {"type": "boolean"},
					"confidence": {"type": "number"},
					"reason": {"type": "string"},
				},
			},
		}
	},
}


def ai_cost(model, input_tokens, output_tokens) -> float:
	price_in, price_out = AI_PRICES.get(model) or next(
		(v for k, v in AI_PRICES.items() if cstr(model).startswith(k)), max(AI_PRICES.values())
	)
	return (cint(input_tokens) * price_in + cint(output_tokens) * price_out) / 1e6


def ai_spent_this_month() -> float:
	return flt(
		frappe.db.sql(
			f"select sum(cost) from `tab{EVENT}` where event = 'ai_checked' and at >= %s",
			get_first_day(nowdate()),
		)[0][0]
	)


def _ai_budget_left(setting) -> float:
	budget = flt(setting.get("image_ai_monthly_budget"))
	return float("inf") if budget <= 0 else budget - ai_spent_this_month()


def product_context(product) -> str:
	"""What the AI is told about the product."""
	fields = ["name", "item_name", "brand", "item_group", "description"]
	if frappe.db.has_column("Item", "gender"):
		fields.append("gender")
	item = frappe.db.get_value("Item", product, fields, as_dict=1)
	colours = frappe.db.sql_list(
		"""select distinct va.attribute_value from `tabItem Variant Attribute` va
		join tabItem v on v.name = va.parent
		where v.variant_of = %s and v.disabled = 0 and va.attribute in ('Color', 'Colour', 'Cor')
		limit 8""",
		product,
	)
	lines = [
		f"Product: {item.item_name}",
		f"Brand: {item.brand}",
		f"Category: {item.item_group}",
		f"Item code: {item.name}",
	]
	if item.get("gender"):
		lines.append(f"For: {item.gender}")
	if colours:
		lines.append("Colour(s) in the ERP: " + ", ".join(colours))
	description = strip_html(cstr(item.description)).strip()
	if description and description.lower() != cstr(item.item_name).strip().lower():
		lines.append(f"Description: {description[:300]}")
	return "\n".join(lines)


def _openai(setting, content):
	try:
		from openai import APIConnectionError, APIStatusError, OpenAI
	except ImportError:
		raise AIStop(_("The OpenAI library isn't installed on this server (bench setup requirements)"))

	key = ai_key(setting)
	if not key:
		raise AIStop(_("No OpenAI key in Shopify Setting"))
	client = OpenAI(api_key=key, timeout=90, max_retries=2)
	model = ai_model(setting)
	try:
		return model, client.responses.create(
			model=model,
			instructions=AI_INSTRUCTIONS,
			input=[{"role": "user", "content": content}],
			text={"format": {"type": "json_schema", "name": "photo_check", "schema": AI_SCHEMA, "strict": True}},
			reasoning={"effort": "low"},
		)
	except APIStatusError as e:
		if e.status_code in (401, 403):
			raise AIStop(_("OpenAI refused the key ({0})").format(e.status_code))
		if e.status_code == 429:
			raise AIStop(_("OpenAI quota or rate limit reached: {0}").format(cstr(e.message)[:150]))
		if e.status_code == 404:
			raise AIStop(_("OpenAI doesn't know the model {0}").format(model))
		raise ImageFailed(_("OpenAI answered {0}: {1}").format(e.status_code, cstr(e.message)[:200]))
	except APIConnectionError as e:
		raise AIStop(_("OpenAI didn't answer: {0}").format(cstr(e)[:150]))


def ai_check_product(product, names=None, setting=None, approve_sure=None) -> str:
	"""Ask the AI about the product's photos waiting for review (one request per
	product, all its photos together), record the verdicts and act on them:
	- sure match: approved when auto-approve is on (or `approve_sure`);
	- clear mismatch: rejected when auto-approve is on (or `approve_sure`);
	- anything else stays To review, with the AI's opinion shown to the person."""
	import base64

	setting = setting or frappe.get_doc(SETTING_DOCTYPE)
	if not ai_enabled(setting):
		raise AIStop(_("No OpenAI key in Shopify Setting"))
	if _ai_budget_left(setting) <= 0:
		raise AIStop(_("This month's AI budget ({0} USD) is used up").format(flt(setting.get("image_ai_monthly_budget"))))
	if approve_sure is None:
		approve_sure = bool(cint(setting.get("image_auto_approve")))

	filters = {"product": product, "status": "Checked"}
	if names:
		filters["name"] = ["in", names]
	else:
		filters["ai_model"] = ["is", "not set"]
	recs = [frappe.get_doc(IMAGE, n) for n in frappe.get_all(IMAGE, filters=filters, pluck="name", order_by="view_index")]
	if not recs:
		raise NothingToDo(_("No photo waiting for the AI check"))

	content = [{"type": "input_text", "text": product_context(product) + f"\n\nThere are {len(recs)} photos."}]
	sent = []
	for rec in recs:
		try:
			status, ctype, data = fetch(rec.thumb_url)
		except requests.RequestException:
			continue
		if status != 200 or not ctype.startswith("image/"):
			continue
		sent.append(rec)
		content.append({"type": "input_text", "text": f"Photo {len(sent)} ({rec.view}):"})
		content.append(
			{"type": "input_image", "detail": "low", "image_url": f"data:{ctype.split(';')[0]};base64," + base64.b64encode(data).decode()}
		)
	if not sent:
		raise NothingToDo(_("The photos couldn't be read from the brand's server"))

	model, response = _openai(setting, content)
	usage = response.usage
	cost = ai_cost(model, usage.input_tokens, usage.output_tokens)
	try:
		verdicts = {cint(v["photo"]): v for v in json.loads(response.output_text)["photos"]}
	except Exception:
		log_event("ai_checked", product=product, cost=cost, details={"model": model, "error": "unreadable answer"})
		raise ImageFailed(_("The AI's answer couldn't be read"))

	threshold = ai_min_confidence(setting)
	minimum = ai_min_show(setting)
	approved, rejected = 0, 0
	results = {"match": 0, "unsure": 0, "mismatch": 0}
	for index, rec in enumerate(sent, 1):
		v = verdicts.get(index)
		if not v:
			continue
		score = match_score(v)
		v["match"] = score
		v["result"] = "match" if score >= threshold else "mismatch" if score < max(minimum, 0.2) else "unsure"
		results[v["result"]] += 1
		_set(rec, ai_model=model, ai_confidence=score * 100, ai_cost=cost / len(sent),
			ai_verdict=json.dumps(v, ensure_ascii=False))
		if approve_sure and v["result"] == "match":
			_set(rec, status="Approved", decided_by="AI check", decided_at=now(), next_try_at=None)
			log_event("approved", product=product, image=rec.name, actor_type="Rule",
				details={"by": "AI check", "match": score, "reason": v["reason"]})
			approved += 1
		elif score < minimum or (approve_sure and v["result"] == "mismatch"):
			# below the minimum set in Shopify Setting: not worth a person's time
			reason = _("AI match {0}%: {1}").format(round(score * 100), v["reason"])
			_set(rec, status="Rejected", decided_by="AI check", decided_at=now(), reject_reason=reason[:140])
			log_event("rejected", product=product, image=rec.name, actor_type="Rule",
				details={"by": "AI check", "match": score, "reason": reason})
			rejected += 1
	log_event("ai_checked", product=product, cost=cost, details={
		"model": model, "photos": len(sent), "input_tokens": usage.input_tokens, "output_tokens": usage.output_tokens,
		"verdicts": {r.view: (verdicts.get(i) or {}).get("result") for i, r in enumerate(sent, 1)},
	})
	parts = [_("AI: {0} match, {1} not sure, {2} wrong").format(results["match"], results["unsure"], results["mismatch"])]
	if approved:
		parts.append(_("{0} approved").format(approved))
	if rejected:
		parts.append(_("{0} rejected").format(rejected))
	left = len(sent) - approved - rejected
	if left:
		parts.append(_("{0} for a person to review").format(left))
	return " · ".join(parts)


def get_photos(product, setting=None, publish_now=False) -> str:
	"""Manual or automatic run for one product: look up its photos, let the AI
	check them, and (publish_now) approve sure matches and send them to Shopify."""
	setting = setting or frappe.get_doc(SETTING_DOCTYPE)
	template = frappe.db.get_value("Item", product, "variant_of") or product
	notes = []
	try:
		notes.append(find_for_product(template, setting))
	except NothingToDo as e:
		pending_ai = frappe.get_all(IMAGE, filters={"product": template, "status": "Checked", "ai_model": ["is", "not set"]}, limit=1)
		approved = frappe.db.exists(IMAGE, {"product": template, "status": "Approved"})
		if not pending_ai and not (publish_now and approved):
			raise
	if ai_enabled(setting):
		try:
			notes.append(ai_check_product(template, setting=setting, approve_sure=True if publish_now else None))
		except NothingToDo:
			pass
		except AIStop:
			if not publish_now:
				raise
			notes.append(_("AI check unavailable: photos wait for review"))
	if publish_now:
		if trial_mode(setting):
			notes.append(_("trial mode: not published"))
		else:
			sent = 0
			for name in frappe.get_all(IMAGE, filters={"product": template, "status": "Approved"}, pluck="name", order_by="view_index"):
				try:
					publish(name, wait=False)
					sent += 1
				except NothingToDo:
					pass
			if sent:
				notes.append(_("{0} sent to Shopify").format(sent))
	return " · ".join(n for n in notes if n)


# ---------------------------------------------------------------------------
# Shopify (GraphQL)
# ---------------------------------------------------------------------------

ADD_MEDIA = """
mutation AddProductImage($product: ProductUpdateInput!, $media: [CreateMediaInput!]) {
  productUpdate(product: $product, media: $media) {
    product { id media(first: 250) { nodes { id status mediaContentType } } }
    userErrors { field message }
  }
}"""
# (Shopify answers "using last without before is not supported" to media(last: 1):
# read the list from the start and take the photo that wasn't there before)

PRODUCT_MEDIA = """
query ProductMediaList($id: ID!) {
  product(id: $id) { media(first: 250) { nodes { id alt status mediaContentType } } }
}"""

MEDIA_STATUS = """
query ProductImageStatus($ids: [ID!]!) {
  nodes(ids: $ids) { id ... on MediaImage { status mediaErrors { code details message } } }
}"""

FILE_DELETE = """
mutation RemoveFailedImage($ids: [ID!]!) {
  fileDelete(fileIds: $ids) { deletedFileIds userErrors { field message } }
}"""

PRODUCT_DELETE_MEDIA = """
mutation RemoveFailedProductImage($product: ID!, $ids: [ID!]!) {
  productDeleteMedia(productId: $product, mediaIds: $ids) { deletedMediaIds mediaUserErrors { field message } }
}"""


def gid(kind, value) -> str:
	value = cstr(value)
	return value if value.startswith("gid://") else f"gid://shopify/{kind}/{value}"


def graphql(query, variables) -> dict:
	"""Run a GraphQL request in the current Shopify session, waiting out throttling.
	(ShopifyAPI's own GraphQL client has no timeout and prints errors.)"""
	from shopify.resources.graphql import GraphQL

	client = GraphQL()  # endpoint + access token of the active session
	headers = dict({"Accept": "application/json", "Content-Type": "application/json"}, **client.headers)
	for attempt in range(6):
		try:
			response = requests.post(
				client.endpoint, json={"query": query, "variables": variables}, headers=headers, timeout=(10, 60)
			)
		except requests.RequestException as e:
			raise ShopWideError(_("Shopify didn't answer: {0}").format(cstr(e)[:120]))
		code = response.status_code
		if code == 429:
			time.sleep(min(2 ** attempt, 10))
			continue
		if code in (401, 402, 403, 423) or code >= 500:
			raise ShopWideError(_("Shopify answered {0}").format(code))
		if code != 200:
			raise ImageFailed(_("Shopify answered {0}: {1}").format(code, cstr(response.text)[:200]))
		data = response.json() or {}
		errors = data.get("errors") or []
		if isinstance(errors, (str, dict)):
			errors = [errors if isinstance(errors, dict) else {"message": errors}]
		if any(cstr((e.get("extensions") or {}).get("code")) == "THROTTLED" for e in errors):
			time.sleep(min(2 ** attempt, 10))
			continue
		if any(cstr((e.get("extensions") or {}).get("code")) == "ACCESS_DENIED" for e in errors):
			raise ImageFailed(_("The Shopify app has no access for this: {0}").format(cstr(errors[0].get("message"))[:200]))
		if errors:
			raise ImageFailed("; ".join(cstr(e.get("message")) for e in errors)[:500])
		return data.get("data") or {}
	raise ShopWideError(_("Shopify kept asking us to slow down"))


def _product_media(product_id) -> list:
	"""The product's photos in Shopify (id, alt, status), oldest first."""
	data = graphql(PRODUCT_MEDIA, {"id": gid("Product", product_id)})
	return (((data.get("product") or {}).get("media") or {}).get("nodes")) or []


def _left_over_media(media, alt):
	"""Id of a photo on the product with this alt text that no photo record owns."""
	candidates = [m.get("id") for m in media if m.get("id") and cstr(m.get("alt")) == cstr(alt)]
	if not candidates:
		return None
	owned = set(frappe.get_all(IMAGE, filters={"shopify_media_id": ["in", candidates]}, pluck="shopify_media_id"))
	free = [c for c in candidates if c not in owned]
	return free[0] if free else None


def _alt_text(rec) -> str:
	return rec.item_name if not cint(rec.view_index) else f"{rec.item_name} ({rec.view})"


def publish(name, wait=True, manual=False) -> str:
	"""Give Shopify the photo's address; Shopify downloads and hosts it.
	Trial mode stops the automatic runs; a person's Publish (`manual`) still sends."""
	from ecommerce_integrations.shopify.connection import temp_shopify_session

	rec = frappe.get_doc(IMAGE, name)
	if rec.status != "Approved":
		raise NothingToDo(_("Not approved ({0})").format(_(rec.status)))
	if trial_mode() and not manual:
		raise NothingToDo(_("Trial mode is on: nothing is published"))
	product_id = rec.shopify_product_id or shopify_product_id(rec.product)
	if not product_id:
		raise NothingToDo(_("The product isn't in Shopify yet"))

	@temp_shopify_session
	def send():
		before = _product_media(product_id)
		left_over = _left_over_media(before, _alt_text(rec))
		if left_over:
			# an earlier attempt added this photo but never got its id back: use it, don't add a copy
			media_id, reused = left_over, True
		else:
			data = graphql(
				ADD_MEDIA,
				{
					"product": {"id": gid("Product", product_id)},
					"media": [{"originalSource": rec.source_url, "alt": _alt_text(rec), "mediaContentType": "IMAGE"}],
				},
			)
			payload = data.get("productUpdate") or {}
			errors = payload.get("userErrors") or []
			if errors:
				message = "; ".join(cstr(e.get("message")) for e in errors)[:500]
				_set(rec, status="Failed", last_error=message, attempts=cint(rec.attempts) + 1)
				log_event("failed", product=rec.product, image=rec.name, details={"stage": "send", "error": message})
				frappe.db.commit()
				raise ImageFailed(message)
			nodes = (((payload.get("product") or {}).get("media") or {}).get("nodes")) or []
			old = {m.get("id") for m in before}
			new = [n for n in nodes if n.get("id") not in old]
			media_id, reused = (new[-1]["id"] if new else None), False
		_set(rec, status="Publishing", shopify_media_id=media_id, shopify_product_id=product_id, attempts=cint(rec.attempts) + 1, last_error=None)
		details = {"media": media_id, "address": rec.source_url}
		if reused:
			details["reused"] = 1
		log_event("sent", product=rec.product, image=rec.name, details=details)
		frappe.db.commit()

		# Shopify downloads the photo in the background: wait a little for the outcome
		for pause in (2, 3, 5) if wait and media_id else ():
			time.sleep(pause)
			if _poll([rec.name]).get(rec.name) != "Publishing":
				break

	send()
	status = frappe.db.get_value(IMAGE, rec.name, "status")
	if status == "Failed":
		raise ImageFailed(frappe.db.get_value(IMAGE, rec.name, "last_error"))
	return {
		"Live": _("Live in Shopify"),
		"Publishing": _("Sent; Shopify is still processing it"),
		"Approved": _("Shopify couldn't download it; will try again"),
	}.get(status, status)


def _poll(names) -> dict:
	"""Read Shopify's status for published photos and move them on."""
	recs = [frappe.get_doc(IMAGE, n) for n in names]
	recs = [r for r in recs if r.status == "Publishing" and r.shopify_media_id]
	if not recs:
		return {}
	data = graphql(MEDIA_STATUS, {"ids": [r.shopify_media_id for r in recs]})
	nodes = {cstr(n.get("id")): n for n in (data.get("nodes") or []) if n}
	result = {}
	for rec in recs:
		node = nodes.get(cstr(rec.shopify_media_id))
		result[rec.name] = _apply_status(rec, node)
	frappe.db.commit()
	return result


def _apply_status(rec, node) -> str:
	if node is None:
		_set(rec, status="Failed", last_error=_("Shopify no longer has this photo"))
		log_event("failed", product=rec.product, image=rec.name, details={"stage": "processing", "error": "media not found"})
		return "Failed"
	status = node.get("status")
	if status == "READY":
		_set(rec, status="Live", live_at=now())
		log_event("live", product=rec.product, image=rec.name, details={"media": rec.shopify_media_id})
		_publish_product_with_photo(rec)
		return "Live"
	if status != "FAILED":
		return "Publishing"

	errors = node.get("mediaErrors") or []
	codes = {cstr(e.get("code")) for e in errors}
	message = "; ".join(f"{e.get('code')}: {e.get('message') or e.get('details') or ''}".strip() for e in errors) or "FAILED"
	_remove_media(rec)
	if codes & RETRY_CODES and cint(rec.attempts) < MAX_PUBLISH_ATTEMPTS:
		_set(
			rec,
			status="Approved",
			shopify_media_id=None,
			last_error=message,
			next_try_at=add_to_date(now_datetime(), minutes=30 * cint(rec.attempts)),
		)
		log_event("failed_will_retry", product=rec.product, image=rec.name, details={"error": message, "attempt": rec.attempts})
		return "Approved"
	_set(rec, status="Failed", shopify_media_id=None, last_error=message)
	log_event("failed", product=rec.product, image=rec.name, details={"stage": "processing", "error": message})
	return "Failed"


def _publish_product_with_photo(rec) -> None:
	"""Setting "Publish products once they have a photo": the first live photo
	puts an enabled product with stock on the online store. Done once per
	product, so a product someone took off the store later stays off."""
	setting = _setting()
	if not cint(setting.get("image_publish_product")) or trial_mode(setting):
		return
	product_id = rec.shopify_product_id or shopify_product_id(rec.product)
	if not product_id or frappe.db.exists(EVENT, {"product": rec.product, "event": "product_published"}):
		return
	from ecommerce_integrations.shopify.catalogue import SkipProduct, _mapping, _publish_product

	if frappe.db.get_value("Item", rec.product, "disabled"):
		return
	warehouses = tuple(_mapping()) or ("",)
	stock = frappe.db.sql(
		"""select sum(b.actual_qty) from tabBin b join tabItem i on i.name = b.item_code
		where b.warehouse in %s and (i.name = %s or i.variant_of = %s)""",
		(warehouses, rec.product, rec.product),
	)[0][0]
	if flt(stock) <= 0:
		return
	try:
		note = _publish_product(product_id)
		log_event("product_published", product=rec.product, image=rec.name, actor_type="Rule", details={"reason": note})
	except SkipProduct:
		pass
	except Exception as e:
		log_event("product_publish_failed", product=rec.product, image=rec.name, actor_type="Rule", details={"error": cstr(e)[:300]})


def _remove_media(rec) -> None:
	"""Take a failed photo off the product so it doesn't sit there broken."""
	media = rec.shopify_media_id
	if not media:
		return
	try:
		graphql(FILE_DELETE, {"ids": [media]})
		return
	except ImageFailed:
		pass  # e.g. the app has no write_files access
	try:
		graphql(PRODUCT_DELETE_MEDIA, {"product": gid("Product", rec.shopify_product_id), "ids": [media]})
	except ImageFailed as e:
		log_event("cleanup_failed", product=rec.product, image=rec.name, details={"media": media, "error": cstr(e)})


# ---------------------------------------------------------------------------
# Scheduled runs
# ---------------------------------------------------------------------------

PUBLISH_JOB = "shopify.images.publish"
FIND_JOB = "shopify.images.find"
PUBLISH_BATCH = 200
AI_JOB = "shopify.images.ai"
AI_CATCH_UP_PRODUCTS = 100


def _ai_pending(limit=AI_CATCH_UP_PRODUCTS) -> list:
	"""Products with photos waiting for their AI score."""
	return frappe.db.sql_list(
		f"""select product from `{'tab' + IMAGE}` where status = 'Checked' and ai_model is null
		group by product order by min(creation) limit {cint(limit)}"""
	)


def _waiting_matches(setting, limit=500) -> list:
	"""Scored photos waiting for review that reach the automatic approval match."""
	if not cint(setting.get("image_auto_approve")):
		return []
	return frappe.db.sql_list(
		f"""select name from `{'tab' + IMAGE}` where status = 'Checked' and ai_model is not null
		and ai_confidence >= %s and ai_verdict like %s order by product, view_index limit {cint(limit)}""",
		(ai_min_confidence(setting) * 100, '%"result": "match"%'),
	)


def approve_waiting_matches(setting) -> int:
	"""With "Approve and publish photos automatically" on, photos that were
	already waiting reach the same decision as new ones."""
	done = 0
	for name in _waiting_matches(setting):
		rec = frappe.get_doc(IMAGE, name)
		_set(rec, status="Approved", decided_by="AI check", decided_at=now(), next_try_at=None)
		log_event("approved", product=rec.product, image=rec.name, actor_type="Rule",
			details={"by": "AI check", "match": flt(rec.ai_confidence) / 100})
		done += 1
	frappe.db.commit()
	return done


def ai_catch_up() -> None:
	"""Every 15 minutes: photos found while the AI couldn't run (no key yet,
	budget used up, an outage) get their score, so none waits unscored; with
	automatic approval on, waiting photos that reach its match are approved."""
	setting = frappe.get_doc(SETTING_DOCTYPE)
	if not is_enabled(setting) or not ai_enabled(setting):
		return
	frappe.set_user("Administrator")
	approve_waiting_matches(setting)
	for product in _ai_pending():
		try:
			ai_check_product(product, setting=setting)
		except NothingToDo:
			pass
		except ImageFailed as e:
			log_event("ai_failed", product=product, details={"error": cstr(e)[:300]})
		except AIStop as e:
			# say it once in a while, not every 15 minutes
			if not frappe.db.exists(EVENT, {"event": "ai_stopped", "at": [">", add_to_date(now_datetime(), hours=-6)]}):
				log_event("ai_stopped", details={"reason": cstr(e)})
			frappe.db.commit()
			return
		frappe.db.commit()


def _enqueue(method, job_name) -> None:
	from ecommerce_integrations.shopify.catalogue import _catalogue_queue, _is_queued

	if not _is_queued(job_name):
		frappe.enqueue(method, queue=_catalogue_queue(), timeout=3 * 3600, job_name=job_name)


def run_scheduled_publish() -> None:
	"""Every 15 minutes (cron, default queue): if there is something to follow
	or publish, hand it to the Shopify queue."""
	setting = frappe.get_doc(SETTING_DOCTYPE)
	if not is_enabled(setting):
		return
	if ai_enabled(setting) and (_ai_pending(limit=1) or _waiting_matches(setting, limit=1)):
		_enqueue("ecommerce_integrations.shopify.images.ai_catch_up", AI_JOB)
	if not setting.is_enabled():
		return
	if frappe.db.exists(IMAGE, {"status": "Publishing"}) or (
		not trial_mode(setting) and _due_for_publishing(limit=1)
	):
		_enqueue("ecommerce_integrations.shopify.images.publish_cycle", PUBLISH_JOB)


def _due_for_publishing(limit=PUBLISH_BATCH) -> list:
	return frappe.db.sql_list(
		f"""select name from `{'tab' + IMAGE}`
		where status = 'Approved' and (next_try_at is null or next_try_at <= now())
		order by product, view_index limit {cint(limit)}"""
	)


def publish_cycle() -> None:
	"""Follow photos Shopify is processing, then send approved ones that are due."""
	from ecommerce_integrations.shopify.activity import Tracker
	from ecommerce_integrations.shopify.connection import temp_shopify_session

	setting = frappe.get_doc(SETTING_DOCTYPE)
	if not is_enabled(setting) or not setting.is_enabled():
		return
	frappe.set_user("Administrator")
	try:
		temp_shopify_session(poll_all)()
	except ShopWideError:
		return
	if trial_mode(setting):
		return

	due = _due_for_publishing()
	sent = 0
	with Tracker("images_publish", _("Publishing photos"), total=len(due), queue="shopify") as tracker:
		for done, name in enumerate(due, 1):
			try:
				publish(name, wait=False)
				sent += 1
			except (NothingToDo, ImageFailed):
				pass
			except ShopWideError:
				break
			finally:
				frappe.db.commit()
			tracker.step(done)
	if sent:
		time.sleep(10)  # most photos are processed within seconds
		try:
			temp_shopify_session(poll_all)()
		except ShopWideError:
			pass


def poll_all() -> None:
	publishing = frappe.get_all(IMAGE, filters={"status": "Publishing"}, pluck="name", order_by="modified")
	for i in range(0, len(publishing), 50):
		_poll(publishing[i : i + 50])


def run_nightly() -> None:
	setting = frappe.get_doc(SETTING_DOCTYPE)
	if is_enabled(setting) and cint(setting.get("image_find_nightly")):
		_enqueue("ecommerce_integrations.shopify.images.find_cycle", FIND_JOB)


NIGHT_KEY = "shopify_images:done_tonight"
FIND_BATCH_SECONDS = 15 * 60


def _past_stop_time(setting) -> bool:
	"""The automatic run stops at the "Stop by" time (a morning hour)."""
	from frappe.utils import get_time, nowtime

	stop = setting.get("image_auto_stop_at")
	if not stop:
		return False
	now_t, stop_t = get_time(nowtime()), get_time(stop)
	return stop_t <= now_t < get_time("18:00:00")


def find_cycle(continued=0) -> None:
	"""Automatic run: products chosen by the switches in Shopify Setting are
	looked up and checked by the AI. Sure matches are approved only when
	auto-approve is on; the 15-minute run publishes them (not in trial mode).
	Works in 15-minute batches, queued again behind other Shopify work, until
	the night's limit or the "Stop by" time."""
	from ecommerce_integrations.shopify.activity import Tracker
	from ecommerce_integrations.shopify.catalogue import photo_candidates

	setting = frappe.get_doc(SETTING_DOCTYPE)
	if not is_enabled(setting):
		return
	frappe.set_user("Administrator")
	cache = frappe.cache()
	done = 0 if not cint(continued) else cint(cache.get_value(NIGHT_KEY, expires=True))
	limit = cint(setting.get("image_auto_limit")) or 200
	if done >= limit or _past_stop_time(setting):
		return
	products = photo_candidates(
		{
			"in_stock": setting.get("image_auto_in_stock"),
			"in_shopify": setting.get("image_auto_in_shopify"),
			"without_photo": setting.get("image_auto_without_photo"),
			"include_disabled": not cint(setting.get("image_auto_enabled")),
		},
		limit=limit - done,
	)
	began = time.monotonic()
	with Tracker("images_find", _("Looking for photos"), total=limit, queue="shopify") as tracker:
		for position, product in enumerate(products, 1):
			if _past_stop_time(setting):
				log_event("auto_run_stopped", details={"reason": "stop time", "done": done})
				break
			try:
				get_photos(product, setting)
			except NothingToDo as e:
				# remembered, so products that can't be found (code outside the brand's
				# pattern, every photo rejected) don't take a place every night
				log_event("skipped", product=product, details={"reason": cstr(e)})
			except (SourceUnavailable, ImageFailed):
				pass
			except AIStop as e:
				log_event("ai_stopped", details={"reason": cstr(e)})
				frappe.db.commit()
				break
			frappe.db.commit()
			done += 1
			cache.set_value(NIGHT_KEY, done, expires_in_sec=20 * 3600)
			tracker.step(done, force=True)
			time.sleep(0.2)  # be polite to the brands' servers
			if position < len(products) and time.monotonic() - began > FIND_BATCH_SECONDS:
				frappe.enqueue(
					"ecommerce_integrations.shopify.images.find_cycle", queue=_find_queue(),
					timeout=3600, job_name=FIND_JOB, continued=1,
				)
				return


def _find_queue() -> str:
	from ecommerce_integrations.shopify.catalogue import _catalogue_queue

	return _catalogue_queue()
