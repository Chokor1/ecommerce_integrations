"""Shopify Catalogue page: ERPNext products side by side with Shopify.

One row per product as Shopify sees it: a template item (its variants become
Shopify variants) or a simple item. Stock is summed over the warehouses mapped
to Shopify locations (or one of them, when the store filter is set). Shopify's
own state (status, publication) comes from the Shopify Catalogue Product copy,
refreshed hourly and after every upload, so the page never waits on Shopify.
"""

import csv
import io
import json
import time

import frappe
from frappe import _
from frappe.utils import cint, cstr, flt, get_datetime, now
from shopify.collection import PaginatedIterator
from shopify.resources import Product, Variant

from ecommerce_integrations.shopify.connection import temp_shopify_session
from ecommerce_integrations.shopify.constants import (
	ITEM_SELLING_RATE_FIELD,
	ITEM_SYNC_FIELD,
	MODULE_NAME,
	SETTING_DOCTYPE,
)

SNAPSHOT = "Shopify Catalogue Product"
ROLE = "Shopify Catalogue Manager"
ROLES = ("System Manager", ROLE)  # who may open the page and run its actions
REVIEW_ROLE = "Shopify Image Reviewer"  # may open the page to approve or reject photos
VIEW_ROLES = ROLES + (REVIEW_ROLE,)
IMAGE = "Shopify Product Image"
PAGE_LENGTH = 50
PAGE_LENGTHS = (20, 50, 100, 500)
EXPORT_LIMIT = 20000
BULK_LIMIT = 20000
CHUNK_SECONDS = 180  # a job hands the queue back to other Shopify work this often
MAX_VARIANTS = 100  # Shopify REST limit per product

JOB_KEY = "shopify_catalogue:job"
JOB_NAME = "shopify.catalogue.job"
JOB_TARGETS_KEY = "shopify_catalogue:job_targets"
REFRESH_JOB_NAME = "shopify.catalogue.refresh"
REFRESHED_KEY = "shopify_catalogue:refreshed_at"
RETRY_METHOD = "ecommerce_integrations.shopify.product.retry_item_upload"

# Sidebar sections. Each is a condition on the product rollup `p`.
BUCKETS = {
	"all": "1 = 1",
	"not_in_shopify": "p.product_id is null and p.disabled = 0 and p.stock > 0",
	"partial": "p.product_id is not null and p.disabled = 0 and p.unlinked > 0",
	"missing_price": "p.disabled = 0 and p.unpriced > 0 and (p.stock > 0 or p.product_id is not null)",
	"pending": "p.pending > 0",
	"disabled_live": "p.disabled = 1 and p.shopify_status = 'active'",
	"in_shopify": "p.product_id is not null",
	"not_published": "p.product_id is not null and p.shopify_status is not null"
	" and (p.shopify_status <> 'active' or p.published = 0)",
	"no_stock": "p.product_id is not null and p.stock <= 0 and p.shopify_status = 'active'",
	"price_diff": "p.product_id is not null and p.price_diffs > 0",
	# in stock and in Shopify, but customers can't see it
	"to_publish": "p.product_id is not null and p.disabled = 0 and p.stock > 0 and p.shopify_status is not null"
	" and (p.shopify_status <> 'active' or p.published = 0)",
	# not on the store yet, and nothing is missing: publish it
	# in Shopify or not: Publish creates it, sends its approved photos and puts it on the store
	"ready_to_publish": "p.disabled = 0 and p.stock > 0"
	" and (p.product_id is null or (p.shopify_status is not null and (p.shopify_status <> 'active' or p.published = 0)"
	" and p.unlinked_in_stock = 0))"
	" and (ifnull(p.shopify_image, '') <> '' or p.img_live > 0 or p.img_approved > 0)"
	" and p.unpriced = 0 and p.max_rate > 0 and p.needs_fix = 0 and p.pending = 0",
	# customers see it, but there is nothing to sell
	"live_no_stock": "p.product_id is not null and p.stock <= 0 and p.shopify_status = 'active' and p.published = 1",
	"needs_fix": "p.needs_fix = 1",
	# in Shopify without a photo, and none found or on its way
	"img_missing": "p.product_id is not null and p.disabled = 0 and ifnull(p.shopify_image, '') = ''"
	" and p.img_active = 0",
}

# Filters that combine with any product view and with each other
FACETS = {
	"shopify": {
		"no": "p.product_id is null",
		"yes": "p.product_id is not null",
		"published": "p.shopify_status = 'active' and p.published = 1",
		"unpublished": BUCKETS["not_published"],
		"partly": "p.product_id is not null and p.unlinked > 0",
	},
	"stock": {"yes": "p.stock > 0", "no": "p.stock <= 0"},
	"price": {"has": "p.max_rate > 0", "missing": "p.unpriced > 0", "differs": "p.price_diffs > 0"},
	"photo": {
		"in_shopify": "ifnull(p.shopify_image, '') <> ''",
		"found": "ifnull(p.shopify_image, '') = '' and p.img_active > 0",
		"review": "p.img_waiting > 0",
		"without": "ifnull(p.shopify_image, '') = '' and p.img_active = 0",
		"has": "(ifnull(p.shopify_image, '') <> '' or p.img_active > 0)",
	},
	"state": {"enabled": "p.disabled = 0", "disabled": "p.disabled = 1"},
}


def photo_condition(options: dict) -> str:
	"""SQL condition on the rollup `p` for photo candidates. `options`: in_stock,
	in_shopify, without_photo, include_disabled (truthy values)."""
	conds = ["p.brand in %(photo_brands)s"]
	if not cint(options.get("include_disabled")):
		conds.append("p.disabled = 0")
	if cint(options.get("in_stock")):
		conds.append("p.stock > 0")
	if cint(options.get("in_shopify")):
		conds.append("p.product_id is not null")
	if cint(options.get("without_photo")):
		conds.append("ifnull(p.shopify_image, '') = '' and p.img_active = 0")
	return "(" + " and ".join(conds) + ")"


def _bucket_conds(filters: dict) -> dict:
	# Find photos: enabled products only, unless the State filter says otherwise
	return dict(BUCKETS, img_get=photo_condition({"include_disabled": bool(filters.get("state"))}))


# Photo sections: rows are photos (Shopify Product Image), not products
IMAGE_BUCKETS = {
	"img_review": "Checked",
	"img_ready": "Approved",
	"img_publishing": "Publishing",
	"img_live": "Live",
	"img_failed": "Failed",
	"img_rejected": "Rejected",
}

# Column sorting: "<column>_<asc|desc>". Ties fall back to the name.
SORT_COLUMNS = {
	"name": "p.item_name",
	"stock": "p.stock",
	"variants": "p.linked_variants",
	"price": "p.max_rate",
	"status": "p.shopify_status",
}
SHOPIFY_SORT_COLUMNS = {
	"name": "sp.title",
	"stock": "sp.total_inventory",
	"variants": "sp.variants_count",
	"price": "sp.title",
	"status": "sp.status",
}
DEFAULT_SORT = "p.stock desc, p.item_name asc"
SORTS = {"stock": DEFAULT_SORT}  # kept for callers that need the default order


def _order_by(sort: str, shopify_only=False) -> str:
	column, _sep, direction = cstr(sort).rpartition("_")
	if direction not in ("asc", "desc"):
		column, direction = cstr(sort), "desc" if cstr(sort) in ("stock", "price", "variants") else "asc"
	columns = SHOPIFY_SORT_COLUMNS if shopify_only else SORT_COLUMNS
	if column not in columns:
		return "sp.title asc" if shopify_only else DEFAULT_SORT
	tie = "sp.title asc" if shopify_only else "p.item_name asc"
	# empty values (no price, not in Shopify) always go last
	return f"{columns[column]} is null, {columns[column]} {direction}, {tie}"


class SkipProduct(Exception):
	"""The product can't be sent as it is (no price, disabled...): report, go on."""


class Note(str):
	"""A job result that went through but has something to report (variants
	left out): counted as done and listed under the job's Details."""

	warn = True


# ---------------------------------------------------------------------------
# Reading
# ---------------------------------------------------------------------------


def _check_access(roles=ROLES):
	frappe.only_for(roles)


def _can_manage() -> bool:
	return bool(set(frappe.get_roles()) & set(ROLES))


def ensure_role() -> None:
	"""Create the Shopify Catalogue Manager role (patch + after_install).
	Give it to a user to let them use the Shopify Catalogue page."""
	if not frappe.db.exists("Role", ROLE):
		frappe.get_doc(
			{"doctype": "Role", "role_name": ROLE, "desk_access": 1, "is_custom": 0}
		).insert(ignore_permissions=True)


def _rate_column() -> str:
	return ITEM_SELLING_RATE_FIELD if frappe.db.has_column("Item", ITEM_SELLING_RATE_FIELD) else None


def _product_sql() -> str:
	rate = _rate_column()
	rate_i = f"ifnull(i.`{rate}`, 0)" if rate else "0"
	rate_v = f"ifnull(v.`{rate}`, 0)" if rate else "0"
	gender = "i.gender" if frappe.db.has_column("Item", "gender") else "null"
	sync = f"ifnull(i.`{ITEM_SYNC_FIELD}`, 1)" if frappe.db.has_column("Item", ITEM_SYNC_FIELD) else "1"

	return f"""
		select i.name as item_code, i.item_name, i.brand, i.item_group, {gender} as gender,
			i.image, i.disabled, i.has_variants, i.creation,
			ifnull(st.stock, 0) as stock,
			if(i.has_variants, ifnull(vs.variants, 0), 1) as variants,
			if(i.has_variants, ifnull(vs.linked_variants, 0), if(lk.name is null, 0, 1)) as linked_variants,
			if(i.has_variants, ifnull(vs.unpriced, 0), if(i.disabled = 0 and {rate_i} <= 0, 1, 0)) as unpriced,
			if(i.has_variants, ifnull(vs.unlinked_in_stock, 0), 0) as unlinked_in_stock,
			if(i.has_variants, ifnull(vs.unlinked, 0), if(lk.name is null, 1, 0)) as unlinked,
			if(i.has_variants, ifnull(vs.missing_priced, 0), if(lk.name is null and {rate_i} > 0, 1, 0)) as missing_priced,
			if(i.has_variants, vs.min_rate, nullif({rate_i}, 0)) as min_rate,
			if(i.has_variants, vs.max_rate, nullif({rate_i}, 0)) as max_rate,
			lk.integration_item_code as product_id,
			{sync} as shopify_sync,
			sp.status as shopify_status, ifnull(sp.published, 0) as published,
			sp.image as shopify_image, sp.title as shopify_title, sp.tags as shopify_tags,
			if(i.has_variants, ifnull(vs.price_diffs, 0),
				if(lk.name is not null and json_value(sp.variant_prices, concat('$."', lk.variant_id, '"')) is not null and abs(json_value(sp.variant_prices, concat('$."', lk.variant_id, '"')) - {rate_i}) >= 1, 1, 0)) as price_diffs,
			if(i.name in %(needs_fix)s, 1, 0) as needs_fix,
			ifnull(rt.pending, 0) as pending,
			ifnull(im.active, 0) as img_active, ifnull(im.waiting, 0) as img_waiting, ifnull(im.live, 0) as img_live, ifnull(im.approved, 0) as img_approved
		from tabItem i
		left join (
			select if(ifnull(it.variant_of, '') = '', it.name, it.variant_of) as product,
				sum(b.actual_qty) as stock
			from tabBin b join tabItem it on it.name = b.item_code
			where b.warehouse in %(warehouses)s
			group by 1
		) st on st.product = i.name
		left join (
			select v.variant_of as product,
				sum(v.disabled = 0) as variants,
				sum(v.disabled = 0 and e.name is not null) as linked_variants,
				sum(v.disabled = 0 and {rate_v} <= 0) as unpriced,
				sum(v.disabled = 0 and e.name is null and ifnull(vb.stock, 0) > 0) as unlinked_in_stock,
				sum(v.disabled = 0 and e.name is null) as unlinked,
				sum(v.disabled = 0 and e.name is null and {rate_v} > 0) as missing_priced,
				min(if(v.disabled = 0, nullif({rate_v}, 0), null)) as min_rate,
				max(if(v.disabled = 0, nullif({rate_v}, 0), null)) as max_rate,
				sum(v.disabled = 0 and e.name is not null and json_value(spv.variant_prices, concat('$."', e.variant_id, '"')) is not null
					and abs(json_value(spv.variant_prices, concat('$."', e.variant_id, '"')) - {rate_v}) >= 1) as price_diffs
			from tabItem v
			left join `tabEcommerce Item` e
				on e.erpnext_item_code = v.name and e.integration = '{MODULE_NAME}'
			left join `tab{SNAPSHOT}` spv on spv.name = e.integration_item_code
			left join (
				select item_code, sum(actual_qty) as stock from tabBin
				where warehouse in %(warehouses)s group by item_code
			) vb on vb.item_code = v.name
			where ifnull(v.variant_of, '') <> ''
			group by v.variant_of
		) vs on vs.product = i.name
		left join `tabEcommerce Item` lk
			on lk.erpnext_item_code = i.name and lk.integration = '{MODULE_NAME}'
		left join `tab{SNAPSHOT}` sp on sp.name = lk.integration_item_code
		left join (
			select if(ifnull(it.variant_of, '') = '', it.name, it.variant_of) as product, count(*) as pending
			from `tabEcommerce Integration Log` l
			join tabItem it on it.name = json_unquote(json_extract(l.request_data, '$.item_code'))
			where l.method = %(retry_method)s and l.status = 'Error'
			group by 1
		) rt on rt.product = i.name
		left join (
			select product, sum(status in ('Checked', 'Approved', 'Publishing', 'Live')) as active,
				sum(status = 'Checked') as waiting, sum(status = 'Live') as live,
				sum(status in ('Approved', 'Publishing')) as approved
			from `tab{IMAGE}` group by product
		) im on im.product = i.name
		where ifnull(i.variant_of, '') = ''
	"""


NEEDS_FIX_KEY = "shopify_catalogue:needs_fix"


def needs_data_fix() -> dict:
	"""{template: variants with a problem}: an enabled variant missing a value
	for one of the template's first 3 attributes, or sharing its whole option
	combination with another enabled variant. Cached 10 minutes (about a
	second of work on a large catalogue)."""
	cached = frappe.cache().get_value(NEEDS_FIX_KEY, expires=True)
	if cached is not None:
		return cached

	attrs = """
		from tabItem v
		join `tabItem Variant Attribute` ta
			on ta.parent = v.variant_of and ta.parenttype = 'Item' and ta.idx <= 3
		left join `tabItem Variant Attribute` va
			on va.parent = v.name and va.parenttype = 'Item' and va.attribute = ta.attribute
		where v.disabled = 0 and ifnull(v.variant_of, '') <> ''"""
	result = {}
	for template, count in frappe.db.sql(
		f"""select variant_of, count(*) from (
			select v.name, v.variant_of {attrs}
			group by v.name, v.variant_of
			having count(*) > count(nullif(trim(va.attribute_value), ''))
		) x group by variant_of"""
	):
		result[template] = cint(count)
	for template, count in frappe.db.sql(
		f"""select variant_of, sum(n) from (
			select variant_of, combo, count(*) as n from (
				select v.name, v.variant_of,
					group_concat(lower(trim(ifnull(va.attribute_value, ''))) order by ta.idx separator '|') as combo,
					count(*) = count(nullif(trim(va.attribute_value), '')) as complete
				{attrs}
				group by v.name, v.variant_of
			) c where complete group by variant_of, combo having count(*) > 1
		) d group by variant_of"""
	):
		result[template] = result.get(template, 0) + cint(count)
	frappe.cache().set_value(NEEDS_FIX_KEY, result, expires_in_sec=600)
	return result


def _setting():
	return frappe.get_cached_doc(SETTING_DOCTYPE)


def _mapping() -> dict:
	"""{ERPNext warehouse: Shopify location name or id}, in mapping order."""
	setting = _setting()
	return {
		row.erpnext_warehouse: (row.shopify_location_name or row.shopify_location_id)
		for row in setting.shopify_warehouse_mapping
	}


def _context(filters: dict):
	"""SQL pieces shared by counts, rows and export."""
	mapping = _mapping()
	store = filters.get("store")
	warehouses = [store] if store in mapping else list(mapping)
	values = {
		"warehouses": tuple(warehouses) or ("",),
		"retry_method": RETRY_METHOD,
		"needs_fix": tuple(needs_data_fix()) or ("",),
		"photo_brands": tuple(frappe.get_all("Shopify Image Source", filters={"enabled": 1}, pluck="brand")) or ("",),
	}

	conds = []
	if filters.get("search"):
		values["search"] = f"%{cstr(filters['search']).strip()}%"
		conds.append(
			"(p.item_code like %(search)s or p.item_name like %(search)s"
			" or exists (select 1 from tabItem sv where sv.variant_of = p.item_code and sv.name like %(search)s))"
		)
	if cint(filters.get("has_price")):
		conds.append("p.max_rate > 0")
	# "Sync to Shopify": items switched off are left out unless asked for
	sync = filters.get("sync")
	if sync == "off":
		conds.append("p.shopify_sync = 0")
	elif sync != "all":
		conds.append("p.shopify_sync = 1")
	for key, choices in FACETS.items():
		if filters.get(key) in choices:
			conds.append(f"({choices[filters[key]]})")
	for key in ("brand", "item_group", "gender"):
		if filters.get(key):
			values[key] = filters[key]
			conds.append(f"p.{key} = %({key})s")

	where = " and ".join(conds) or "1 = 1"
	return f"({_product_sql()}) p", where, values


def _only_shopify_where(filters: dict, values: dict) -> str:
	where = [
		f"""sp.name not in (select integration_item_code from `tabEcommerce Item`
			where integration = '{MODULE_NAME}' and ifnull(integration_item_code, '') <> '')"""
	]
	if filters.get("search"):
		values["search"] = f"%{cstr(filters['search']).strip()}%"
		where.append("(sp.title like %(search)s or sp.skus like %(search)s or sp.name like %(search)s)")
	return " and ".join(where)


@frappe.whitelist()
def get_catalogue(bucket="not_in_shopify", filters=None, start=0, sort="stock_desc", page_length=PAGE_LENGTH, with_counts=1):
	"""One batch of rows. The page loads the next batch as the table is
	scrolled to its end; counts are only needed with the first batch."""
	_check_access(VIEW_ROLES)
	filters = frappe.parse_json(filters) or {}
	start = max(cint(start), 0)
	page_length = cint(page_length) if cint(page_length) in PAGE_LENGTHS else PAGE_LENGTH
	if not _can_manage():  # photo reviewers only see the photo sections
		bucket = bucket if bucket in IMAGE_BUCKETS else "img_review"
		counts = _image_counts(filters) if cint(with_counts) else None
		rows = _image_rows(bucket, filters, start, page_length)
		return {"rows": rows, "total": counts.get(bucket, 0) if counts else None, "counts": counts,
			"nav": _image_counts({}) if counts else None, "start": start, "page_length": page_length}
	base, where, values = _context(filters)
	only_values = {}
	_only_shopify_where(filters, only_values)

	counts = _counts(filters) if cint(with_counts) else None

	if bucket in IMAGE_BUCKETS:
		rows = _image_rows(bucket, filters, start, page_length)
	elif bucket == "only_shopify":
		rows = frappe.db.sql(
			f"""select sp.name as product_id, sp.title as item_name, sp.status as shopify_status,
				sp.published, sp.image as shopify_image, sp.variants_count as variants,
				sp.total_inventory as shopify_inventory, sp.vendor as brand, sp.product_type as item_group,
				sp.skus
			from `tab{SNAPSHOT}` sp where {_only_shopify_where(filters, only_values)}
			order by {_order_by(sort, shopify_only=True)} limit %(start)s, {page_length}""",
			dict(only_values, start=start),
			as_dict=1,
		)
	else:
		conds = _bucket_conds(filters)
		bucket = bucket if bucket in conds else "all"
		order = _order_by(sort)
		rows = frappe.db.sql(
			f"select p.* from {base} where {where} and {conds[bucket]} order by {order}"
			f" limit %(start)s, {page_length}",
			dict(values, start=start),
			as_dict=1,
		)
		_add_store_stock(rows)

	return {
		"rows": rows,
		"total": counts.get(bucket, 0) if counts else None,
		"counts": counts,
		"nav": _nav_counts() if counts else None,
		"start": start,
		"page_length": page_length,
	}


def photo_candidates(options: dict, limit=200) -> list:
	"""Products for the automatic photo run, most stock first; skips products
	looked up without result in the last week."""
	from ecommerce_integrations.shopify.images import EVENT, NOT_FOUND_RECHECK_DAYS

	base, where, values = _context({})
	return frappe.db.sql_list(
		f"""select p.item_code from {base} where {where} and {photo_condition(options)}
			and p.img_active = 0
			and not exists (select 1 from `tab{EVENT}` ev where ev.product = p.item_code
				and ev.event in ('not_found', 'skipped') and ev.at > now() - interval {NOT_FOUND_RECHECK_DAYS} day)
		order by p.stock desc, p.item_name limit {cint(limit)}""",
		values,
	)


NAV_KEY = "shopify_catalogue:nav"


def _nav_counts() -> dict:
	"""Rows in every view with no filter, for the sidebar. Kept for a minute (the
	same rollup as the page counts); photo counts are always fresh."""
	nav = frappe.cache().get_value(NAV_KEY, expires=True)
	if nav is None:
		nav = _counts({})
		frappe.cache().set_value(NAV_KEY, nav, expires_in_sec=60)
	return dict(nav, **_image_counts({}))


def _image_where(filters: dict, values: dict) -> str:
	conds = []
	if filters.get("search"):
		values["search"] = f"%{cstr(filters['search']).strip()}%"
		conds.append("(pi.product like %(search)s or pi.item_name like %(search)s)")
	for key in ("brand", "item_group", "gender"):
		if filters.get(key) and frappe.db.has_column("Item", key):
			values[key] = filters[key]
			conds.append(f"it.`{key}` = %({key})s")
	return " and ".join(conds) or "1 = 1"


def _waiting_for_ai() -> bool:
	"""With the AI on, photos without a score aren't shown for review: the
	15-minute run scores them first."""
	from ecommerce_integrations.shopify import images

	return images.is_enabled() and images.ai_enabled()


def _image_status_cond(bucket: str) -> str:
	cond = "pi.status = %(status)s"
	if bucket == "img_review" and _waiting_for_ai():
		cond += " and pi.ai_model is not null"
	return cond


def _image_counts(filters: dict) -> dict:
	values = {}
	where = _image_where(filters, values)
	rows = frappe.db.sql(
		f"""select pi.status, pi.ai_model is null, count(*) from `tab{IMAGE}` pi join tabItem it on it.name = pi.product
		where {where} group by 1, 2""",
		values,
	)
	by_status, unscored = {}, 0
	for status, no_score, n in rows:
		by_status[status] = by_status.get(status, 0) + cint(n)
		if status == "Checked" and no_score:
			unscored += cint(n)
	counts = {key: cint(by_status.get(status)) for key, status in IMAGE_BUCKETS.items()}
	if _waiting_for_ai():
		counts["img_review"] -= unscored
		counts["img_ai_pending"] = unscored
	return counts


def _image_rows(bucket, filters, start, page_length) -> list:
	values = {"status": IMAGE_BUCKETS[bucket], "start": start}
	where = _image_where(filters, values) + " and " + _image_status_cond(bucket)
	# photos of a product together (the page shows them as one group); the
	# review queue by product, the others most recently changed product first
	order = (
		"pi.product, pi.view_index" if bucket in ("img_review", "img_ready")
		else f"(select max(x.modified) from `tab{IMAGE}` x where x.product = pi.product and x.status = pi.status) desc, pi.product, pi.view_index"
	)
	return frappe.db.sql(
		f"""select pi.name, pi.product, pi.item_name, pi.status, pi.view, pi.view_index, pi.source,
			pi.width, pi.height, pi.thumb_url, pi.source_url, pi.check_result, pi.reject_reason,
			pi.decided_by, pi.decided_at, pi.last_error, pi.attempts, pi.next_try_at, pi.live_at,
			pi.shopify_product_id, pi.ai_verdict, pi.ai_confidence, pi.ai_model, it.brand
		from `tab{IMAGE}` pi join tabItem it on it.name = pi.product
		where {where}
		order by {order} limit %(start)s, {cint(page_length)}""",
		values,
		as_dict=1,
	)


def _counts(filters: dict) -> dict:
	"""Rows in every view, for the given filters."""
	base, where, values = _context(filters)
	only_values = {}
	only_where = _only_shopify_where(filters, only_values)
	counts = frappe.db.sql(
		f"select {', '.join(f'sum({cond}) as `{key}`' for key, cond in _bucket_conds(filters).items())} from {base} where {where}",
		values,
		as_dict=1,
	)[0]
	counts = {key: cint(value) for key, value in counts.items()}
	counts["only_shopify"] = cint(frappe.db.sql(f"select count(*) from `tab{SNAPSHOT}` sp where {only_where}", only_values)[0][0])
	counts.update(_image_counts(filters))
	return counts


def _add_store_stock(rows) -> None:
	"""Per-store stock for the visible products (shown on hover / in the panel)."""
	codes = [r.item_code for r in rows if r.item_code]
	mapping = _mapping()
	if not codes or not mapping:
		return
	data = frappe.db.sql(
		"""select if(ifnull(it.variant_of, '') = '', it.name, it.variant_of) as product,
			b.warehouse, sum(b.actual_qty) as qty
		from tabBin b join tabItem it on it.name = b.item_code
		where b.warehouse in %(warehouses)s and (it.name in %(codes)s or it.variant_of in %(codes)s)
		group by 1, 2""",
		{"warehouses": tuple(mapping), "codes": tuple(codes)},
		as_dict=1,
	)
	per_product = {}
	for d in data:
		per_product.setdefault(d.product, {})[d.warehouse] = flt(d.qty)
	for row in rows:
		stores = per_product.get(row.item_code, {})
		row["stores"] = [{"store": mapping[w], "qty": stores.get(w, 0)} for w in mapping]


@frappe.whitelist()
def get_meta():
	"""Filter options and page facts, read once when the page opens."""
	_check_access(VIEW_ROLES)
	from ecommerce_integrations.shopify import activity

	setting = _setting()
	cache = frappe.cache()

	def distinct(column):
		if not frappe.db.has_column("Item", column):
			return []
		return frappe.db.sql_list(
			f"""select distinct `{column}` from tabItem
			where ifnull(variant_of, '') = '' and ifnull(`{column}`, '') <> '' order by 1"""
		)

	options = cache.get_value("shopify_catalogue:options")
	if not options:
		options = {"brands": distinct("brand"), "item_groups": distinct("item_group"), "genders": distinct("gender")}
		cache.set_value("shopify_catalogue:options", options, expires_in_sec=600)

	shop = cstr(setting.shopify_url).replace("https://", "").replace("http://", "").strip("/")
	return dict(
		options,
		stores=[{"warehouse": w, "name": n} for w, n in _mapping().items()],
		shop=shop,
		shop_handle=shop.replace(".myshopify.com", ""),
		enabled=bool(setting.is_enabled()),
		new_products_active=bool(setting.sync_new_item_as_active),
		price_sync=_price_sync_state(setting),
		snapshot=_snapshot_state(),
		job=_get_job(),
		activities=activity.current(),
		can_manage=_can_manage(),
		sync_errors=_recent_sync_errors(),
		images=_images_state(setting),
	)


def _recent_sync_errors() -> int:
	"""Shopify sync failures of the last 7 days, for the "Sync errors" link."""
	return cint(
		frappe.db.sql(
			"""select count(*) from `tabEcommerce Integration Log`
			where integration = %s and status in ('Error', 'Failed')
			and creation >= now() - interval 7 day""",
			MODULE_NAME,
		)[0][0]
	)


@frappe.whitelist()
def get_ai_costs(month=None, start=0):
	"""What the AI photo check cost: one month in detail (totals, per day, every
	request) and the last 12 months. From the photo history: each AI request is
	an "ai_checked" event carrying its cost and tokens."""
	_check_access()
	from frappe.utils import add_months, get_first_day, get_last_day, getdate, nowdate

	from ecommerce_integrations.shopify import images

	today = getdate(nowdate())
	first = get_first_day(f"{month}-01") if month else get_first_day(today)
	last = get_last_day(first)
	span = {"from": first, "to": add_months(first, 1)}
	where = "event = 'ai_checked' and at >= %(from)s and at < %(to)s"
	photos = "cast(ifnull(json_unquote(json_extract(details, '$.photos')), 0) as unsigned)"
	tokens = lambda key: f"cast(ifnull(json_unquote(json_extract(details, '$.{key}')), 0) as unsigned)"

	total = frappe.db.sql(
		f"""select count(*) as requests, count(distinct product) as products, ifnull(sum({photos}), 0) as photos,
			ifnull(sum(cost), 0) as cost, ifnull(sum({tokens('input_tokens')}), 0) as input_tokens,
			ifnull(sum({tokens('output_tokens')}), 0) as output_tokens
		from `tabShopify Image Event` where {where}""",
		span,
		as_dict=1,
	)[0]
	decided = dict(
		frappe.db.sql(
			"""select event, count(*) from `tabShopify Image Event`
			where event in ('approved', 'rejected') and actor_type = 'Rule' and details like '%%AI check%%'
				and at >= %(from)s and at < %(to)s group by event""",
			span,
		)
	)
	days = {
		cstr(d.day): d
		for d in frappe.db.sql(
			f"""select date(at) as day, count(*) as requests, count(distinct product) as products, sum(cost) as cost
			from `tabShopify Image Event` where {where} group by date(at)""",
			span,
			as_dict=1,
		)
	}
	daily = []
	day = first
	while day <= last:
		d = days.get(cstr(day)) or {}
		daily.append({"day": cstr(day), "cost": flt(d.get("cost"), 6), "requests": cint(d.get("requests")), "products": cint(d.get("products"))})
		day = frappe.utils.add_days(day, 1)

	year_from = add_months(get_first_day(today), -11)
	monthly = frappe.db.sql(
		f"""select date_format(at, '%%Y-%%m') as month, count(*) as requests, count(distinct product) as products,
			ifnull(sum({photos}), 0) as photos, sum(cost) as cost
		from `tabShopify Image Event` where event = 'ai_checked' and at >= %(from)s
		group by 1 order by 1 desc""",
		{"from": year_from},
		as_dict=1,
	)
	rows = frappe.db.sql(
		f"""select ev.at, ev.product, it.item_name, it.brand, ev.actor, ev.actor_type, ev.cost, {photos} as photos,
			{tokens('input_tokens')} as input_tokens, {tokens('output_tokens')} as output_tokens,
			json_unquote(json_extract(ev.details, '$.model')) as model, json_extract(ev.details, '$.verdicts') as verdicts
		from `tabShopify Image Event` ev left join tabItem it on it.name = ev.product
		where ev.event = 'ai_checked' and ev.at >= %(from)s and ev.at < %(to)s
		order by ev.at desc limit %(start)s, 50""",
		dict(span, start=max(cint(start), 0)),
		as_dict=1,
	)
	setting = _setting()
	budget = flt(setting.get("image_ai_monthly_budget"))
	current = first == get_first_day(today)
	projected = None
	if current and today.day >= 3 and total.cost:
		projected = flt(total.cost) / today.day * last.day
	return {
		"month": first.strftime("%Y-%m"),
		"current": current,
		"budget": budget,
		"model": images.ai_model(setting),
		"total": total,
		"per_product": flt(total.cost) / total.products if total.products else 0,
		"projected": projected,
		"approved_by_ai": cint(decided.get("approved")),
		"rejected_by_ai": cint(decided.get("rejected")),
		"daily": daily,
		"monthly": monthly,
		"rows": rows,
		"start": cint(start),
	}


def _images_state(setting) -> dict:
	from ecommerce_integrations.shopify import images

	return {
		"enabled": images.is_enabled(setting),
		"trial": images.trial_mode(setting),
		"ai": images.ai_enabled(setting),
		"ai_model": images.ai_model(setting),
		"ai_spent": round(images.ai_spent_this_month(), 4),
		"ai_budget": flt(setting.get("image_ai_monthly_budget")),
		"auto_approve": bool(cint(setting.get("image_auto_approve"))),
		"publish_product": bool(cint(setting.get("image_publish_product"))),
		"min_show": round(images.ai_min_show(setting) * 100),
		"min_approve": round(images.ai_min_confidence(setting) * 100),
		"nightly": bool(cint(setting.get("image_find_nightly"))),
		"per_product": images.photos_per_product(setting),
		"sources": frappe.get_all("Shopify Image Source", filters={"enabled": 1}, pluck="brand"),
	}


def _price_sync_state(setting) -> dict:
	from ecommerce_integrations.shopify import pricing

	return {
		"enabled": pricing.is_enabled(setting),
		"price_list": setting.get("shopify_price_list"),
		"tax_category": setting.get("tax_category"),
	}


def _snapshot_state() -> dict:
	refreshed = frappe.cache().get_value(REFRESHED_KEY)
	if not refreshed:
		refreshed = frappe.db.sql(f"select max(modified) from `tab{SNAPSHOT}`")[0][0]
	return {
		"refreshed_at": cstr(refreshed) if refreshed else None,
		"products": frappe.db.count(SNAPSHOT),
		"refreshing": _is_queued(REFRESH_JOB_NAME),
	}


@frappe.whitelist()
def get_product_detail(item_code):
	_check_access(VIEW_ROLES)
	item = frappe.db.get_value(
		"Item",
		item_code,
		["name", "item_name", "item_group", "brand", "image", "disabled", "has_variants", "description"],
		as_dict=1,
	)
	if not item:
		frappe.throw(_("Item {0} not found").format(item_code))

	mapping = _mapping()
	rate = _rate_column()
	names = (
		frappe.get_all("Item", filters={"variant_of": item_code}, pluck="name", order_by="name")
		if item.has_variants
		else [item.name]
	)
	variants = []
	if names:
		info = {
			d.name: d
			for d in frappe.get_all(
				"Item",
				filters={"name": ["in", names]},
				fields=["name", "item_name", "disabled"] + ([rate] if rate else []),
			)
		}
		attrs = {}
		for a in frappe.get_all(
			"Item Variant Attribute",
			filters={"parent": ["in", names]},
			fields=["parent", "attribute_value"],
			order_by="idx asc",
		):
			attrs.setdefault(a.parent, []).append(cstr(a.attribute_value))
		links = {
			e.erpnext_item_code: e
			for e in frappe.get_all(
				"Ecommerce Item",
				filters={"integration": MODULE_NAME, "erpnext_item_code": ["in", names]},
				fields=["erpnext_item_code", "variant_id", "integration_item_code"],
			)
		}
		stock = {}
		if mapping:
			for b in frappe.get_all(
				"Bin",
				filters={"item_code": ["in", names], "warehouse": ["in", list(mapping)]},
				fields=["item_code", "warehouse", "actual_qty"],
			):
				stock.setdefault(b.item_code, {})[b.warehouse] = flt(b.actual_qty)
		from ecommerce_integrations.shopify.product import validate_variants_for_shopify

		problems = {}
		if item.has_variants:
			enabled = [n for n in names if not cint((info.get(n) or {}).get("disabled"))]
			problems = validate_variants_for_shopify(frappe.get_doc("Item", item_code), enabled).problems
		# what Shopify shows for each linked variant (from the hourly copy)
		shop_prices, snapshots = {}, {}
		for link in links.values():
			product = link.integration_item_code
			if product not in snapshots:
				snapshots[product] = json.loads(frappe.db.get_value(SNAPSHOT, product, "variant_prices") or "{}")
			shop_prices[link.erpnext_item_code] = snapshots[product].get(cstr(link.variant_id))
		pending = {
			json.loads(l.request_data or "{}").get("item_code"): l.message
			for l in frappe.get_all(
				"Ecommerce Integration Log",
				filters={"method": RETRY_METHOD, "status": "Error"},
				fields=["request_data", "message"],
			)
		}
		for name in names:
			d = info.get(name) or frappe._dict(name=name)
			variants.append(
				{
					"item_code": name,
					"label": " / ".join(attrs.get(name, [])) or d.get("item_name") or name,
					"disabled": cint(d.get("disabled")),
					"price": flt(d.get(rate)) if rate else 0,
					"stock": sum(stock.get(name, {}).values()),
					"stores": [{"store": mapping[w], "qty": stock.get(name, {}).get(w, 0)} for w in mapping],
					"in_shopify": name in links,
					"pending": pending.get(name),
					"problem": (problems.get(name) or {}).get("message"),
					"shopify_price": shop_prices.get(name),
				}
			)

	product_id = frappe.db.get_value(
		"Ecommerce Item", {"erpnext_item_code": item_code, "integration": MODULE_NAME}, "integration_item_code"
	)
	snapshot = frappe.db.get_value(SNAPSHOT, product_id, "*", as_dict=1) if product_id else None
	return {
		"item": item,
		"variants": variants,
		"product_id": product_id,
		"shopify": snapshot,
		"images": frappe.get_all(
			IMAGE,
			filters={"product": item_code},
			fields=["name", "status", "view", "thumb_url", "source_url", "width", "height", "reject_reason", "last_error", "check_result"],
			order_by="field(status, 'Live', 'Publishing', 'Approved', 'Checked', 'Failed', 'Rejected', 'Removed'), view_index",
		),
		"image_events": frappe.get_all(
			"Shopify Image Event",
			filters={"product": item_code},
			fields=["at", "event", "actor", "actor_type", "details", "image"],
			order_by="at desc, creation desc",
			limit=20,
		),
	}


# ---------------------------------------------------------------------------
# Shopify copy (snapshot)
# ---------------------------------------------------------------------------

SNAPSHOT_COLUMNS = (
	"product_id",
	"title",
	"status",
	"published",
	"handle",
	"product_type",
	"vendor",
	"variants_count",
	"total_inventory",
	"shopify_updated_at",
	"skus",
	"tags",
	"image",
	"variant_prices",
)


def _snapshot_row(d: dict) -> dict:
	variants = d.get("variants") or []
	updated = cstr(d.get("updated_at"))[:19].replace("T", " ")
	return {
		"product_id": cstr(d.get("id")),
		"title": cstr(d.get("title"))[:140],
		"status": cstr(d.get("status")),
		"published": 1 if d.get("published_at") else 0,
		"handle": cstr(d.get("handle"))[:140],
		"product_type": cstr(d.get("product_type"))[:140],
		"vendor": cstr(d.get("vendor"))[:140],
		"variants_count": len(variants),
		"total_inventory": sum(cint(v.get("inventory_quantity")) for v in variants),
		"shopify_updated_at": get_datetime(updated) if updated else None,
		"skus": ", ".join(cstr(v.get("sku")) for v in variants if v.get("sku"))[:5000],
		"tags": cstr(d.get("tags"))[:2000],
		"image": cstr((d.get("image") or {}).get("src")) or None,
		"variant_prices": json.dumps({cstr(v.get("id")): flt(v.get("price")) for v in variants if v.get("id")}),
	}


def _upsert_snapshot(rows) -> None:
	if not rows:
		return
	stamp = now()
	columns = ("name", "creation", "modified", "owner", "modified_by", "docstatus", "idx") + SNAPSHOT_COLUMNS
	placeholders = ", ".join(["%s"] * len(columns))
	updates = ", ".join(f"`{c}` = values(`{c}`)" for c in ("modified",) + SNAPSHOT_COLUMNS)
	for row in rows:
		values = [row["product_id"], stamp, stamp, "Administrator", "Administrator", 0, 0]
		values += [row[c] for c in SNAPSHOT_COLUMNS]
		frappe.db.sql(
			f"""insert into `tab{SNAPSHOT}` ({', '.join(f'`{c}`' for c in columns)})
			values ({placeholders}) on duplicate key update {updates}""",
			values,
		)


def remember_product(product) -> None:
	"""Keep the copy current after an upload. Never fails the caller."""
	try:
		data = product.to_dict() if hasattr(product, "to_dict") else dict(product)
		if data.get("id"):
			_upsert_snapshot([_snapshot_row(data)])
	except Exception:
		frappe.log_error(title="Shopify Catalogue: snapshot update failed")


def refresh_shopify_snapshot() -> None:
	"""Hourly (and on demand): copy every Shopify product's status/publication."""
	setting = frappe.get_doc(SETTING_DOCTYPE)
	if not setting.is_enabled():
		return
	seen = _fetch_snapshot()
	if seen is None:
		return
	# products deleted in Shopify
	existing = frappe.get_all(SNAPSHOT, pluck="name")
	gone = [name for name in existing if name not in seen]
	for i in range(0, len(gone), 500):
		frappe.db.delete(SNAPSHOT, {"name": ["in", gone[i : i + 500]]})
	frappe.cache().set_value(REFRESHED_KEY, now())
	frappe.db.commit()


@temp_shopify_session
def _fetch_snapshot():
	from ecommerce_integrations.shopify.activity import Tracker

	seen = set()
	fields = "id,title,handle,status,published_at,product_type,vendor,updated_at,variants,image,tags"  # variants carry price
	# the total is last time's count: an estimate
	with Tracker("refresh", _("Reading Shopify"), total=frappe.db.count(SNAPSHOT) or None, approx=True) as tracker:
		for page in PaginatedIterator(Product.find(limit=250, fields=fields)):
			rows = [_snapshot_row(p.to_dict()) for p in page]
			_upsert_snapshot(rows)
			frappe.db.commit()
			seen.update(r["product_id"] for r in rows)
			tracker.step(len(seen), force=True)
			time.sleep(0.5)
	return seen


@frappe.whitelist()
def start_refresh():
	_check_access()
	if not _is_queued(REFRESH_JOB_NAME):
		frappe.enqueue(
			"ecommerce_integrations.shopify.catalogue.refresh_shopify_snapshot",
			queue=_catalogue_queue(),
			timeout=1800,
			job_name=REFRESH_JOB_NAME,
		)
	return _snapshot_state()


@frappe.whitelist()
def get_status():
	_check_access(VIEW_ROLES)
	from ecommerce_integrations.shopify import activity

	return {"job": _get_job(), "snapshot": _snapshot_state(), "activities": activity.current()}


CATALOGUE_QUEUE = "shopify"
JOB_LABELS = {
	"send": "Sending to Shopify",
	"publish": "Publishing",
	"import": "Importing from Shopify",
	"prices": "Updating prices",
	"unpublish": "Hiding from the online store",
	"publish_ready": "Publishing",
	"archive": "Archiving in Shopify",
	"find_images": "Looking for photos",
	"get_publish": "Getting and publishing photos",
	"ai_check": "AI photo check",
	"publish_images": "Publishing photos",
}


def _queues() -> list:
	"""Queues Shopify work can be on: long, plus the Catalogue's own if set up."""
	return ["long"] + ([CATALOGUE_QUEUE] if CATALOGUE_QUEUE in (frappe.get_conf().get("workers") or {}) else [])


def _catalogue_queue() -> str:
	"""Catalogue actions run on their own queue ("shopify": a worker set up via
	common_site_config "workers" + bench setup supervisor) so they don't wait
	behind the stock sync or the no-stock update on "long". Falls back to "long" when no worker listens to it, so a
	job can never sit in a queue nobody serves."""
	if CATALOGUE_QUEUE in _queues():
		try:
			from frappe.utils.background_jobs import get_queue, get_workers

			if get_workers(get_queue(CATALOGUE_QUEUE)):
				return CATALOGUE_QUEUE
		except Exception:
			pass
	return "long"


def _is_queued(job_name: str) -> bool:
	from frappe.utils.background_jobs import get_jobs

	site = frappe.local.site
	return job_name in get_jobs(site=site, queue=_queues(), key="job_name").get(site, [])


# ---------------------------------------------------------------------------
# Actions (background jobs, one at a time)
# ---------------------------------------------------------------------------


def _get_job():
	job = frappe.cache().get_value(JOB_KEY)
	if job and job.get("status") in ("queued", "running") and not _is_queued(JOB_NAME):
		# the worker died or was restarted mid-run
		job["status"] = "stopped"
		job["stopped_reason"] = job.get("stopped_reason") or _("The server restarted during the task. Resume carries on from where it stopped.")
		frappe.cache().set_value(JOB_KEY, job)
	return job


def _resolve_targets(item_codes, bucket, filters, key="item_code"):
	if item_codes:
		targets = frappe.parse_json(item_codes)
		return [cstr(t) for t in targets if t][:BULK_LIMIT]

	filters = frappe.parse_json(filters) or {}
	if bucket == "only_shopify":
		values = {}
		return frappe.db.sql_list(
			f"select sp.name from `tab{SNAPSHOT}` sp where {_only_shopify_where(filters, values)}"
			f" order by sp.title limit {BULK_LIMIT}",
			values,
		)
	base, where, values = _context(filters)
	conds = _bucket_conds(filters)
	cond = conds.get(bucket, conds["all"])
	column = "p.product_id" if key == "product_id" else "p.item_code"
	return [
		cstr(v)
		for v in frappe.db.sql_list(
			f"select {column} from {base} where {where} and {cond} and {column} is not null"
			f" order by {SORTS['stock']} limit {BULK_LIMIT}",
			values,
		)
	]


def _start_job(kind: str, targets: list):
	job = _get_job()
	if job and job.get("status") in ("queued", "running"):
		frappe.throw(_("Another Shopify Catalogue task is still running."))
	if not targets:
		frappe.throw(_("Nothing to do: no products match."))

	queue = _catalogue_queue()
	job = {
		"kind": kind,
		# "queued" until a worker picks it up: the page then says what it waits for
		"status": "queued",
		"queue": queue,
		"total": len(targets),
		"done": 0,
		"ok": 0,
		"skipped": 0,
		"failed": 0,
		"current": None,
		"problems": [],
		"started_at": now(),
		"finished_at": None,
		"user": frappe.session.user,
		"stop": False,
	}
	frappe.cache().set_value(JOB_KEY, job)
	frappe.cache().set_value(JOB_TARGETS_KEY, targets)
	_enqueue_job(kind, 0, queue)
	return job


def _enqueue_job(kind: str, start: int, queue: str) -> None:
	frappe.enqueue(
		"ecommerce_integrations.shopify.catalogue.run_job",
		queue=queue,
		timeout=3600,
		job_name=JOB_NAME,
		kind=kind,
		start=start,
	)


@frappe.whitelist()
def resume_job():
	"""Carry on a task that was stopped or interrupted, from where it stopped."""
	_check_access()
	job = _get_job()
	targets = frappe.cache().get_value(JOB_TARGETS_KEY) or []
	if not job or job.get("status") in ("queued", "running"):
		frappe.throw(_("Nothing to resume."))
	start = cint(job.get("next"))
	if start >= len(targets):
		frappe.throw(_("That task has nothing left to do."))
	queue = _catalogue_queue()
	job.update({"status": "queued", "queue": queue, "stop": False, "stopped_reason": None, "finished_at": None,
		"user": frappe.session.user})
	frappe.cache().set_value(JOB_KEY, job)
	_enqueue_job(job["kind"], start, queue)
	return job


@frappe.whitelist()
def send_to_shopify(item_codes=None, bucket=None, filters=None):
	_check_access()
	return _start_job("send", _resolve_targets(item_codes, bucket, filters))


@frappe.whitelist()
def publish(product_ids=None, bucket=None, filters=None):
	_check_access()
	return _start_job("publish", _resolve_targets(product_ids, bucket, filters, key="product_id"))


@frappe.whitelist()
def set_shopify_sync(item_codes=None, bucket=None, filters=None, value=0):
	"""Switch "Sync to Shopify" for products (and their variants) without saving
	them one by one: no Shopify call, no hooks. Switching off also closes their
	waiting retries."""
	_check_access()
	if not frappe.db.has_column("Item", ITEM_SYNC_FIELD):
		frappe.throw(_("Open Shopify Setting and save it once to add the \"Sync to Shopify\" field to items."))
	value = 1 if cint(value) else 0
	items = _resolve_targets(item_codes, bucket, filters)
	if not items:
		frappe.throw(_("Nothing to do: no products match."))
	done = 0
	for i in range(0, len(items), 500):
		chunk = tuple(items[i : i + 500])
		done += frappe.db.sql(
			f"select count(*) from tabItem where name in %(c)s and ifnull(`{ITEM_SYNC_FIELD}`, 1) <> %(v)s", {"c": chunk, "v": value}
		)[0][0]
		frappe.db.sql(
			f"update tabItem set `{ITEM_SYNC_FIELD}` = %(v)s where name in %(c)s or variant_of in %(c)s", {"c": chunk, "v": value}
		)
		if not value:
			frappe.db.sql(
				"""update `tabEcommerce Integration Log` set status = 'Invalid', message = %(m)s
				where method = %(method)s and status = 'Error'
				and json_unquote(json_extract(request_data, '$.item_code')) in
					(select name from tabItem where name in %(c)s or variant_of in %(c)s)""",
				{"c": chunk, "m": _("Sync to Shopify is off for this item."), "method": RETRY_METHOD},
			)
	frappe.cache().delete_value(NAV_KEY)
	return {"done": cint(done), "total": len(items)}


@frappe.whitelist()
def publish_ready_products(item_codes=None, bucket=None, filters=None):
	"""Ready to publish: create the product in Shopify if it isn't there, send its
	approved photos, put it on the online store. One step for the person."""
	_check_access()
	return _start_job("publish_ready", _resolve_targets(item_codes, bucket or "ready_to_publish", filters))


@frappe.whitelist()
def unpublish(product_ids=None, bucket=None, filters=None):
	"""Hide products from the online store; they stay in Shopify, Active."""
	_check_access()
	return _start_job("unpublish", _resolve_targets(product_ids, bucket, filters, key="product_id"))


@frappe.whitelist()
def archive(product_ids=None, bucket=None, filters=None):
	"""Archive products in Shopify: off every channel, kept with their history;
	Publish brings them back."""
	_check_access()
	return _start_job("archive", _resolve_targets(product_ids, bucket, filters, key="product_id"))


@frappe.whitelist()
def import_from_shopify(product_ids=None, bucket=None, filters=None):
	_check_access()
	return _start_job("import", _resolve_targets(product_ids, "only_shopify", filters))


def _require_price_sync():
	from ecommerce_integrations.shopify import pricing

	if not pricing.is_enabled():
		frappe.throw(
			_("Turn on \"Set Shopify price from a price list\" in Shopify Setting first."),
			title=_("Shopify price"),
		)


@frappe.whitelist()
def preview_prices(item_codes=None, bucket=None, filters=None):
	"""What "Update prices" would do, before doing it."""
	_check_access()
	_require_price_sync()
	from ecommerce_integrations.shopify import pricing

	products = _resolve_targets(item_codes, bucket, filters)
	plan = pricing.plan_prices(pricing.sellable_items(products))
	todo = [r for r in plan if r.field_changed or r.shopify_differs]
	todo.sort(key=lambda r: abs(flt(r.new) - flt(r.shopify if r.shopify_differs else r.old)), reverse=True)
	names = dict(
		frappe.get_all("Item", filters={"name": ["in", [r.item_code for r in todo[:25]]]}, fields=["name", "item_name"], as_list=1)
	) if todo else {}
	return {
		"products": len(products),
		"items": len(plan),
		"change": len(todo),
		"change_erp": sum(1 for r in plan if r.field_changed),
		"change_in_shopify": sum(1 for r in todo if r.linked),
		"shopify_only": sum(1 for r in plan if r.shopify_differs and not r.field_changed),
		"unchanged": sum(1 for r in plan if r.new is not None and not r.field_changed and not r.shopify_differs),
		"no_price": sum(1 for r in plan if r.new is None),
		"sample": [
			{
				"item_code": r.item_code,
				"item_name": names.get(r.item_code),
				"old": r.shopify if r.shopify_differs else r.old,
				"new": r.new,
				"in_shopify": r.linked,
				"from_shopify": bool(r.shopify_differs),
			}
			for r in todo[:25]
		],
		"price_list": _setting().get("shopify_price_list"),
	}


@frappe.whitelist()
def update_prices(item_codes=None, bucket=None, filters=None):
	_check_access()
	_require_price_sync()
	return _start_job("prices", _resolve_targets(item_codes, bucket, filters))


def _require_images():
	from ecommerce_integrations.shopify import images

	if not images.is_enabled():
		frappe.throw(_("Turn on \"Product images\" in Shopify Setting first."), title=_("Product images"))


def _resolve_images(names, bucket, filters) -> list:
	if names:
		return [cstr(n) for n in frappe.parse_json(names) if n][:BULK_LIMIT]
	if bucket not in IMAGE_BUCKETS:
		frappe.throw(_("Choose the photos first."))
	values = {"status": IMAGE_BUCKETS[bucket]}
	where = _image_where(frappe.parse_json(filters) or {}, values) + " and " + _image_status_cond(bucket)
	return frappe.db.sql_list(
		f"""select pi.name from `tab{IMAGE}` pi join tabItem it on it.name = pi.product
		where {where} order by pi.product, pi.view_index limit {BULK_LIMIT}""",
		values,
	)


@frappe.whitelist()
def find_images(item_codes=None, bucket=None, filters=None):
	"""Look photos up on the brands' image servers and let the AI check them
	(background job). Nothing is published."""
	_check_access()
	_require_images()
	return _start_job("find_images", _resolve_targets(item_codes, bucket, filters))


@frappe.whitelist()
def get_and_publish_images(item_codes=None, bucket=None, filters=None):
	"""Find, AI-check, approve sure matches and send them to Shopify (background
	job). Photos the AI isn't sure about wait for a person."""
	from ecommerce_integrations.shopify import images

	_check_access()
	_require_images()
	if images.trial_mode():
		frappe.throw(_("Trial mode is on in Shopify Setting: use Find photos, or turn trial mode off to publish."))
	return _start_job("get_publish", _resolve_targets(item_codes, bucket, filters))


@frappe.whitelist()
def ai_check_images(names=None, bucket=None, filters=None):
	"""Ask the AI again about photos waiting for review (background job, one
	request per product)."""
	from ecommerce_integrations.shopify import images

	_check_access()
	_require_images()
	if not images.ai_enabled():
		frappe.throw(_("Add the OpenAI key in Shopify Setting first."))
	photos = _resolve_images(names, bucket or "img_review", filters)
	products = _unique(frappe.get_all(IMAGE, filters={"name": ["in", photos or [""]], "status": "Checked"}, pluck="product"))
	frappe.cache().set_value("shopify_catalogue:ai_photos", photos, expires_in_sec=6 * 3600)
	return _start_job("ai_check", products)


@frappe.whitelist()
def publish_images(names=None, bucket=None, filters=None):
	"""Send approved photos to Shopify by address (background job)."""
	from ecommerce_integrations.shopify import images

	_check_access()
	_require_images()
	if images.trial_mode():
		frappe.throw(_("Trial mode is on in Shopify Setting: photos are found and reviewed, but not published."))
	return _start_job("publish_images", _resolve_images(names, bucket, filters))


@frappe.whitelist()
def approve_images(names=None, bucket=None, filters=None, ai_matches=0):
	"""Approve photos; with ai_matches, only those the AI rated a sure match."""
	from ecommerce_integrations.shopify import images

	_check_access(VIEW_ROLES)
	_require_images()
	targets = _resolve_images(names, bucket, filters)
	if cint(ai_matches) and targets:
		targets = [
			r.name
			for r in frappe.get_all(IMAGE, filters={"name": ["in", targets]}, fields=["name", "ai_verdict"])
			if '"result": "match"' in cstr(r.ai_verdict)
		]
	return {"done": images.approve(targets)}


@frappe.whitelist()
def reject_images(reason=None, names=None, bucket=None, filters=None):
	from ecommerce_integrations.shopify import images

	_check_access(VIEW_ROLES)
	_require_images()
	if not cstr(reason).strip():
		frappe.throw(_("Say why the photo is rejected."))
	return {"done": images.reject(_resolve_images(names, bucket, filters), reason)}


@frappe.whitelist()
def restore_images(names=None, bucket=None, filters=None):
	"""Rejected photos back to review."""
	from ecommerce_integrations.shopify import images

	_check_access(VIEW_ROLES)
	_require_images()
	return {"done": images.restore(_resolve_images(names, bucket, filters))}


@frappe.whitelist()
def retry_images(names=None, bucket=None, filters=None):
	from ecommerce_integrations.shopify import images

	_check_access()
	_require_images()
	return {"done": images.retry(_resolve_images(names, bucket, filters))}


@frappe.whitelist()
def stop_job():
	_check_access()
	job = _get_job()
	if job and job.get("status") in ("queued", "running"):
		job["stop"] = True
		frappe.cache().set_value(JOB_KEY, job)
	return job


def _handlers() -> dict:
	return {
		"send": _send_product,
		"publish": _publish_product,
		"publish_ready": _publish_ready,
		"unpublish": _unpublish_product,
		"archive": _archive_product,
		"import": _import_product,
		"prices": _update_product_prices,
		"find_images": _find_images,
		"get_publish": _get_and_publish,
		"ai_check": _ai_check,
		"publish_images": _publish_image,
	}


# One product, done while the person waits: no queue behind the stock sync or
# the hourly Shopify read (a single Publish could wait minutes there)
RUN_NOW = ("publish", "publish_ready", "unpublish", "archive")


@frappe.whitelist()
def run_now(kind, target):
	from ecommerce_integrations.shopify.product import _is_shop_wide_error, _short_error

	from ecommerce_integrations.shopify.permissions import as_administrator

	_check_access()
	if kind not in RUN_NOW or not target:
		frappe.throw(_("This can't be done right away."))
	# the role check passed; items and links are written with full rights (as the job does).
	# as_administrator keeps the person's session intact (a bare set_user broke it).
	with as_administrator() as user:
		frappe.flags.in_shopify_item_upload = True
		frappe.flags.shopify_image_actor = user
		try:
			note = _handlers()[kind](cstr(target))
			frappe.db.commit()
			return {"ok": True, "note": cstr(note)}
		except SkipProduct as e:
			return {"ok": False, "note": cstr(e)}
		except Exception as e:
			frappe.db.rollback()
			frappe.clear_last_message()
			if _is_shop_wide_error(e):
				return {"ok": False, "note": _("Shopify is not answering ({0}). Try again later.").format(_short_error(e))}
			return {"ok": False, "note": _short_error(e)}
		finally:
			frappe.flags.in_shopify_item_upload = False
			frappe.flags.shopify_image_actor = None
			frappe.cache().delete_value(NAV_KEY)


def run_job(kind: str, targets=None, start=0):
	"""Work through a Catalogue task in batches of about CHUNK_SECONDS: after each,
	the rest is queued again behind whatever else waits on the Shopify queue
	(stock sync, no-stock update), so a run over thousands of products never
	holds the queue for hours and survives a restart (Resume)."""
	from ecommerce_integrations.shopify.product import _is_database_error, _is_shop_wide_error, _short_error

	handler = _handlers()[kind]
	cache = frappe.cache()
	if targets is None:
		targets = cache.get_value(JOB_TARGETS_KEY) or []
	start = cint(start)
	job = cache.get_value(JOB_KEY) or {}
	if job.get("status") not in ("queued", "running"):
		return  # stopped while this batch waited
	# The caller passed the role check when the job was queued; items and links
	# are created with full rights so a Shopify Catalogue Manager needs no
	# separate permissions on Item / Ecommerce Item. The job records who asked.
	frappe.set_user("Administrator")
	frappe.flags.in_shopify_item_upload = True  # outages are reported here, not logged per call
	frappe.flags.shopify_image_actor = job.get("user")  # photo history records who asked
	from ecommerce_integrations.shopify import activity

	job.update({"status": "running", "running_since": job.get("running_since") or now(), "next": start})
	cache.set_value(JOB_KEY, job)
	if start:
		activity.start("catalogue_job", _(JOB_LABELS.get(kind, kind)), total=len(targets), queue=job.get("queue", "long"))
		activity.progress("catalogue_job", cint(job.get("done")), force=True)
	else:
		activity.start("catalogue_job", _(JOB_LABELS.get(kind, kind)), total=len(targets), queue=job.get("queue", "long"))

	began = time.monotonic()
	end = "finished"
	for index in range(start, len(targets)):
		target = targets[index]
		job = cache.get_value(JOB_KEY) or {}
		if job.get("stop"):
			end = "stopped"
			break
		job["current"] = target
		cache.set_value(JOB_KEY, job)

		outcome, note = "ok", None
		try:
			note = handler(target)
			if getattr(note, "warn", False):
				outcome = "partial"
		except SkipProduct as e:
			outcome, note = "skipped", cstr(e)
		except Exception as e:
			if _is_database_error(e):
				frappe.db.rollback()
			frappe.clear_last_message()
			outcome, note = "failed", _short_error(e)
			if _is_shop_wide_error(e):
				# not counted: Resume tries this one again
				from ecommerce_integrations.shopify.images import AIStopped

				job = cache.get_value(JOB_KEY) or job
				job["stopped_reason"] = note if isinstance(e, AIStopped) else _("Shopify is not answering ({0}). Try again later.").format(note)
				end = "stopped"
				break
		frappe.db.commit()

		job = cache.get_value(JOB_KEY) or job
		_record(job, target, outcome, note)
		job["next"] = index + 1
		cache.set_value(JOB_KEY, job)
		activity.progress("catalogue_job", job["done"])
		if kind not in ("prices",):  # price pushes pace themselves on Shopify's call-limit header
			time.sleep(0.5)  # Shopify REST allows about 2 calls per second
		if index + 1 < len(targets) and time.monotonic() - began > CHUNK_SECONDS:
			if (cache.get_value(JOB_KEY) or {}).get("stop"):
				end = "stopped"
				break
			# let other Shopify work through, then carry on with the rest
			job["current"] = None
			job["batches"] = cint(job.get("batches")) + 1
			cache.set_value(JOB_KEY, job)
			_enqueue_job(kind, index + 1, job.get("queue", "long"))
			frappe.flags.in_shopify_item_upload = False
			frappe.flags.shopify_image_actor = None
			return

	frappe.flags.in_shopify_item_upload = False
	job = cache.get_value(JOB_KEY) or job
	job["status"] = end
	if kind in ("publish_images", "get_publish", "publish_ready") and job.get("ok"):
		_follow_published_photos()
	frappe.flags.shopify_image_actor = None
	activity.finish("catalogue_job")
	job["current"] = None
	job["finished_at"] = now()
	cache.set_value(JOB_KEY, job)
	frappe.cache().delete_value(NAV_KEY)
	frappe.publish_realtime("shopify_catalogue_job", job, user=job.get("user"))


def _find_images(item_code: str) -> str:
	from ecommerce_integrations.shopify import images

	try:
		return images.get_photos(item_code)
	except (images.NothingToDo, images.SourceUnavailable) as e:
		raise SkipProduct(cstr(e))
	except images.AIStop as e:
		raise images.AIStopped(_("AI check stopped: {0}").format(e))


def _get_and_publish(item_code: str) -> str:
	from ecommerce_integrations.shopify import images

	try:
		return images.get_photos(item_code, publish_now=True)
	except (images.NothingToDo, images.SourceUnavailable) as e:
		raise SkipProduct(cstr(e))


def _ai_check(product: str) -> str:
	from ecommerce_integrations.shopify import images

	photos = frappe.cache().get_value("shopify_catalogue:ai_photos") or None
	try:
		return images.ai_check_product(product, names=photos)
	except images.NothingToDo as e:
		raise SkipProduct(cstr(e))
	except images.AIStop as e:
		raise images.AIStopped(_("AI check stopped: {0}").format(e))


def _publish_image(name: str) -> str:
	from ecommerce_integrations.shopify import images

	product, view = frappe.db.get_value(IMAGE, name, ["product", "view"]) or (name, "")
	try:
		return f"{product} · {view}: " + images.publish(name, wait=False)
	except images.NothingToDo as e:
		raise SkipProduct(f"{product} · {view}: {e}")
	except images.ImageFailed as e:
		raise images.ImageFailed(f"{product} · {view}: {e}")


def _follow_published_photos() -> None:
	"""Shopify downloads the photos in the background: read the outcome once
	before the job ends (the 15-minute schedule follows up the rest)."""
	from ecommerce_integrations.shopify import images

	time.sleep(8)
	try:
		temp_shopify_session(images.poll_all)()
		frappe.db.commit()
	except Exception:
		frappe.db.rollback()


def _record(job: dict, target: str, outcome: str, note) -> None:
	job["done"] = cint(job.get("done")) + 1
	if outcome == "partial":  # done, with variants left out: count it and list it
		job["ok"] = cint(job.get("ok")) + 1
	job[outcome] = cint(job.get(outcome)) + 1
	if outcome != "ok":
		problems = job.setdefault("problems", [])
		problems.append({"target": target, "outcome": outcome, "note": note})
		del problems[:-200]


def _update_product_prices(item_code: str) -> str:
	from ecommerce_integrations.shopify import pricing

	stats = pricing.apply_prices(pricing.sellable_items([item_code]))
	if not stats["changed"] and not stats["shopify_fixed"]:
		if stats["no_price"] and not stats["unchanged"]:
			raise SkipProduct(_("No price in the price list"))
		return _("Already up to date")
	parts = []
	if stats["changed"]:
		parts.append(_("{0} prices changed").format(stats["changed"]))
	if stats["shopify_fixed"]:
		parts.append(_("{0} corrected in Shopify").format(stats["shopify_fixed"]))
	note = " · ".join(parts)
	if stats["sent"] - stats["shopify_fixed"] > 0:
		note += " · " + _("{0} sent to Shopify").format(stats["sent"] - stats["shopify_fixed"])
	if stats["failed"]:
		note += " · " + _("{0} waiting to sync").format(stats["failed"])
	return note


def _send_product(item_code: str) -> str:
	from ecommerce_integrations.shopify import pricing
	from ecommerce_integrations.shopify import product as sp

	doc = frappe.get_doc("Item", item_code)
	if doc.disabled:
		raise SkipProduct(_("Disabled in ERPNext"))
	if not sp.sync_enabled(doc) and not sp._is_linked(doc.name):
		raise SkipProduct(_("Sync to Shopify is off for this item"))
	if pricing.is_enabled():
		# never send a stale price: bring the variants to today's price-list price
		pricing.apply_prices(pricing.sellable_items([item_code]))
		doc.reload()

	rate = _rate_column()
	if not doc.has_variants:
		if sp._is_linked(doc.name):
			raise SkipProduct(_("Already in Shopify"))
		if not rate or flt(doc.get(rate)) <= 0:
			raise SkipProduct(_("No Shopify price"))
		sp._upload_erpnext_item(doc)
		return _("Created")

	variants = frappe.get_all(
		"Item",
		filters={"variant_of": doc.name, "disabled": 0},
		fields=["name"] + ([rate] if rate else []),
		order_by="name",
	)
	priced = [v.name for v in variants if rate and flt(v.get(rate)) > 0]
	unpriced = len(variants) - len(priced)
	if not priced:
		raise SkipProduct(_("No variant has a Shopify price"))

	# check every enabled variant (duplicates can involve one already in Shopify)
	check = sp.validate_variants_for_shopify(doc, [v.name for v in variants])
	if check.product_problem:
		raise SkipProduct(check.product_problem)
	left_out = []  # (variant, short reason)

	if not sp._is_linked(doc.name):
		send = [n for n in priced if n in check.valid]
		left_out = [(n, check.problems[n]["short"]) for n in priced if n in check.problems]
		if not send:
			raise SkipProduct(sp.summarize(_unique(check.problems[n]["message"] for n, _r in left_out)))
		_create_product_with_variants(doc, send)
		note = _("Created with {0} variants").format(len(send))
	else:
		missing = [name for name in priced if not sp._is_linked(name)]
		if not missing:
			raise SkipProduct(_("Already in Shopify"))
		send = [n for n in missing if n in check.valid]
		left_out = [(n, check.problems[n]["short"]) for n in missing if n in check.problems]
		if not send:
			raise SkipProduct(sp.summarize(_unique(check.problems[n]["message"] for n, _r in left_out)))
		added = 0
		for name in send:
			try:
				sp._upload_erpnext_item(frappe.get_doc("Item", name), sync_collections=False)
				added += 1
			except sp.VariantDataError as e:
				left_out.append((name, sp._short_error(e)))
			frappe.db.commit()
		if not added:
			raise SkipProduct(sp.summarize([f"{n} ({r})" for n, r in left_out]))
		note = _("Added {0} variants").format(added)

	if unpriced:
		note += " · " + _("{0} without a Shopify price left out").format(unpriced)
	if left_out:
		return Note(note + " · " + _("left out: {0}").format(sp.summarize([f"{n} ({r})" for n, r in left_out])))
	return note


def _unique(values) -> list:
	return list(dict.fromkeys(values))


@temp_shopify_session
def _create_product_with_variants(template, variant_names):
	"""Create a new product with all its variants in one call (instead of one
	upload per variant), then link everything in ERPNext."""
	from ecommerce_integrations.shopify import product as sp

	check = sp.validate_variants_for_shopify(template, variant_names)
	if check.product_problem or check.problems:
		raise SkipProduct(
			check.product_problem or sp.summarize(_unique(p["message"] for p in check.problems.values()))
		)

	setting = frappe.get_doc(SETTING_DOCTYPE)
	product = Product()
	product.published = False
	product.status = "active" if setting.sync_new_item_as_active else "draft"
	sp.map_erpnext_item_to_shopify(shopify_product=product, erpnext_item=template)

	docs = [frappe.get_doc("Item", name) for name in variant_names]
	variants = []
	for d in docs:
		attributes = sp._variant_attributes(d, template)
		if template.is_stock_item:
			attributes["inventory_management"] = "shopify"
		variants.append(attributes)

	# options carry exactly the values the sent variants use, in attribute order
	options = []
	for i, option in enumerate(sp._product_options(template, {})):
		used = {v.get(f"option{i + 1}") for v in variants} - {None, ""}
		values = [value for value in option["values"] if value in used]
		values += sorted(used - set(values), key=cstr)
		options.append({"name": option["name"], "values": values})

	product.options = options
	product.variants = [Variant(v) for v in variants]
	sp._save_product(product)

	sp._insert_ecommerce_item(template, product)
	by_sku = {cstr(v.sku): v for v in product.variants}
	for d in docs:
		variant = by_sku.get(d.item_code)
		if variant:
			sp._insert_ecommerce_item(d, product, variant)

	sp.sync_collections_from_erp_item(product.id, template)
	sp.write_upload_log(status=True, product=product, item=template)


@temp_shopify_session
def _publish_product(product_id: str) -> str:
	from ecommerce_integrations.shopify import product as sp

	item_code = next(iter(frappe.get_all(
		"Ecommerce Item",
		filters={"integration": MODULE_NAME, "integration_item_code": product_id, "variant_of": ["is", "not set"]},
		pluck="erpnext_item_code",
		limit=1,
	)), None)
	if item_code and frappe.db.get_value("Item", item_code, "disabled"):
		raise SkipProduct(_("Disabled in ERPNext"))

	product = Product.find(product_id)
	if product.status == "active" and product.published_at:
		remember_product(product)
		raise SkipProduct(_("Already active and published"))

	product.status = "active"
	product.published = True
	tags = [t.strip() for t in cstr(getattr(product, "tags", "")).split(",") if t.strip()]
	if sp.ERP_DISABLED_TAG in tags:
		product.tags = ", ".join(t for t in tags if t != sp.ERP_DISABLED_TAG)
	sp._save_product(product)
	remember_product(product)
	return _("Active and published")


def _publish_ready(item_code: str) -> str:
	"""One product from Ready to publish: create, photos, publish."""
	from ecommerce_integrations.shopify import images

	from ecommerce_integrations.shopify.images import shopify_product_id

	link = lambda: shopify_product_id(item_code) or frappe.db.get_value(
		"Ecommerce Item", {"erpnext_item_code": item_code, "integration": MODULE_NAME}, "integration_item_code"
	)
	notes = []
	product_id = link()
	if not product_id:
		_send_product(item_code)
		frappe.db.commit()
		product_id = link()
		if not product_id:
			raise Exception(_("Shopify didn't return the new product"))
		notes.append(_("created in Shopify"))
	sent = 0
	for name in frappe.get_all(images.IMAGE, filters={"product": item_code, "status": "Approved"}, pluck="name", order_by="view_index"):
		try:
			images.publish(name, wait=False, manual=True)
			sent += 1
		except images.NothingToDo:
			pass
	if sent:
		notes.append(_("{0} photos sent").format(sent))
	try:
		notes.append(_publish_product(product_id))
	except SkipProduct as e:
		notes.append(cstr(e))
	return " · ".join(notes)


def _unpublish_product(product_id: str) -> str:
	return _set_visibility(product_id, "unpublish")


def _archive_product(product_id: str) -> str:
	return _set_visibility(product_id, "archive")


def _set_visibility(product_id: str, change: str) -> str:
	from ecommerce_integrations.shopify import product as sp

	product = Product.find(product_id)
	if change == "unpublish":
		if not product.published_at:
			remember_product(product)
			raise SkipProduct(_("Already not on the online store"))
		product.published = False
		done = _("Hidden from the online store")
	else:
		if product.status == "archived":
			remember_product(product)
			raise SkipProduct(_("Already archived"))
		product.status = "archived"
		done = _("Archived in Shopify")
	sp._save_product(product)
	remember_product(product)
	return done


def _import_product(product_id: str) -> str:
	from ecommerce_integrations.shopify.page.shopify_import_products.shopify_import_products import (
		_resync_product,
	)

	if not _resync_product(product_id):
		raise Exception(_("Shopify product {0} could not be imported").format(product_id))
	return _("Imported")


# ---------------------------------------------------------------------------
# Export
# ---------------------------------------------------------------------------


@frappe.whitelist()
def export_catalogue(bucket="all", filters=None):
	_check_access()
	filters = frappe.parse_json(filters) or {}
	out = io.StringIO()
	writer = csv.writer(out)

	if bucket == "only_shopify":
		values = {}
		rows = frappe.db.sql(
			f"""select sp.name, sp.title, sp.status, sp.published, sp.vendor, sp.product_type,
				sp.variants_count, sp.total_inventory, sp.skus
			from `tab{SNAPSHOT}` sp where {_only_shopify_where(filters, values)} order by sp.title
			limit {EXPORT_LIMIT}""",
			values,
		)
		writer.writerow(
			["Shopify Product ID", "Title", "Status", "Published", "Vendor", "Type", "Variants", "Shopify Inventory", "SKUs"]
		)
		writer.writerows(rows)
	else:
		base, where, values = _context(filters)
		conds = _bucket_conds(filters)
		cond = conds.get(bucket, conds["all"])
		rows = frappe.db.sql(
			f"""select p.item_code, p.item_name, p.brand, p.item_group, p.gender, p.disabled, p.stock,
				p.variants, p.linked_variants, p.unpriced, p.min_rate, p.max_rate,
				p.product_id, p.shopify_status, p.published, p.pending
			from {base} where {where} and {cond} order by {SORTS['stock']} limit {EXPORT_LIMIT}""",
			values,
		)
		writer.writerow(
			[
				"Item Code",
				"Item Name",
				"Brand",
				"Item Group",
				"Gender",
				"Disabled",
				"Stock (Shopify stores)",
				"Variants",
				"Variants in Shopify",
				"Variants without Shopify price",
				"Lowest Shopify price",
				"Highest Shopify price",
				"Shopify Product ID",
				"Shopify Status",
				"Published",
				"Waiting to sync",
			]
		)
		writer.writerows(rows)

	frappe.response["type"] = "csv"
	frappe.response["doctype"] = f"shopify-catalogue-{bucket}"
	frappe.response["result"] = out.getvalue()


@frappe.whitelist()
def get_asset_version() -> str:
	"""Version of the page's script and stylesheet (newest file time), so the
	loader always fetches the current code. See shopify_catalogue.js."""
	import os

	public = frappe.get_app_path("ecommerce_integrations", "public")
	times = [
		os.path.getmtime(os.path.join(public, path))
		for path in ("js/shopify_catalogue.js", "css/shopify_catalogue.css")
		if os.path.exists(os.path.join(public, path))
	]
	return str(int(max(times))) if times else "0"
