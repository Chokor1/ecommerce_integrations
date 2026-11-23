"""Draft products that have no stock; make them Active again when stock returns.

Shopify Setting "Set products to Draft when they have no stock". A product's
stock is what the stock sync sends: actual − reserved over the warehouses
mapped to Shopify locations, summed over its enabled linked variants.

Only products this module drafted (tag `erp-no-stock`) are reactivated, so a
product drafted by hand in Shopify, or because its item is disabled in
ERPNext (tag `erp-disabled`, see product.map_erpnext_item_to_shopify), stays
as it is. Turning the option off reactivates the products it drafted.

Runs after every stock sync. The Shopify Catalogue copy says which products
need a change, so Shopify is only called for those (read + save each).
"""

import frappe
from frappe.utils import cint, cstr, flt

from ecommerce_integrations.shopify.constants import MODULE_NAME, SETTING_DOCTYPE

NO_STOCK_TAG = "erp-no-stock"
DISABLED_TAG = "erp-disabled"
JOB_NAME = "shopify.stock.status"


def _tags(value) -> list:
	return [t.strip() for t in cstr(value).split(",") if t.strip()]


def queue_stock_status() -> None:
	from ecommerce_integrations.shopify.catalogue import _is_queued

	if not _is_queued(JOB_NAME):
		frappe.enqueue(
			"ecommerce_integrations.shopify.stock_status.sync_status_by_stock",
			queue="long",
			timeout=3600,
			job_name=JOB_NAME,
		)


def product_stock(setting) -> dict:
	"""{shopify product id: available stock} for products with stock items."""
	warehouses = tuple(setting.get_erpnext_to_integration_wh_mapping()) or ("",)
	return {
		product: flt(stock)
		for product, stock in frappe.db.sql(
			"""select e.integration_item_code,
				sum(if(i.disabled = 0, greatest(ifnull(b.actual_qty, 0) - ifnull(b.reserved_qty, 0), 0), 0))
			from `tabEcommerce Item` e
			join tabItem i on i.name = e.erpnext_item_code
			left join tabBin b on b.item_code = i.name and b.warehouse in %(warehouses)s
			where e.integration = %(integration)s and ifnull(e.variant_id, '') <> '' and i.is_stock_item = 1
			group by e.integration_item_code""",
			{"warehouses": warehouses, "integration": MODULE_NAME},
		)
	}


def plan_status_changes(setting) -> tuple:
	"""(to_draft, to_activate) product ids, from the Shopify Catalogue copy."""
	stock = product_stock(setting)
	on = cint(setting.get("draft_when_no_stock"))
	to_draft, to_activate = [], []
	for name, status, tags in frappe.db.sql(
		"select name, status, tags from `tabShopify Catalogue Product` where name in %s",
		(tuple(stock) or ("",),),
	):
		tags = _tags(tags)
		has_stock = stock.get(name, 0) > 0
		if on and status == "active" and not has_stock:
			to_draft.append(name)
		elif status == "draft" and NO_STOCK_TAG in tags and DISABLED_TAG not in tags and (has_stock or not on):
			to_activate.append(name)
	return to_draft, to_activate


def sync_status_by_stock() -> dict:
	setting = frappe.get_doc(SETTING_DOCTYPE)
	stats = {"drafted": 0, "activated": 0, "failed": 0}
	if not setting.is_enabled():
		return stats
	frappe.set_user("Administrator")
	to_draft, to_activate = plan_status_changes(setting)
	for product_id in to_draft:
		_set_status(product_id, draft=True, stats=stats)
	for product_id in to_activate:
		_set_status(product_id, draft=False, stats=stats)
	return stats


def _set_status(product_id, draft: bool, stats: dict) -> None:
	from ecommerce_integrations.shopify.catalogue import remember_product
	from ecommerce_integrations.shopify.product import _is_shop_wide_error

	try:
		product = _change(product_id, draft)
		if product is not None:
			remember_product(product)
			stats["drafted" if draft else "activated"] += 1
	except Exception as e:
		if _is_shop_wide_error(e):
			raise
		stats["failed"] += 1
		frappe.log_error(
			message=f"{product_id}: {e}",
			title="Shopify: no-stock status change failed",
		)
	frappe.db.commit()


def _change(product_id, draft: bool):
	"""Read the product (the copy may be up to an hour old), then change it."""
	from shopify.resources import Product

	from ecommerce_integrations.shopify.connection import temp_shopify_session
	from ecommerce_integrations.shopify.inventory import _call_shopify
	from ecommerce_integrations.shopify.product import _save_product

	@temp_shopify_session
	def change():
		product = _call_shopify(Product.find, product_id)
		tags = _tags(getattr(product, "tags", ""))
		if draft:
			if product.status != "active":
				return product
			product.status = "draft"
			if NO_STOCK_TAG not in tags:
				tags.append(NO_STOCK_TAG)
		else:
			if product.status != "draft" or NO_STOCK_TAG not in tags or DISABLED_TAG in tags:
				return product
			product.status = "active"
			tags = [t for t in tags if t != NO_STOCK_TAG]
		product.tags = ", ".join(tags)
		_call_shopify(_save_product, product)
		return product

	return change()


def first_run_after_migrate() -> None:
	"""Once, after the update: read Shopify (statuses + prices), correct
	prices, then draft/reactivate by stock."""
	from ecommerce_integrations.shopify.catalogue import refresh_shopify_snapshot
	from ecommerce_integrations.shopify.pricing import reconcile_all_prices

	frappe.set_user("Administrator")
	refresh_shopify_snapshot()
	reconcile_all_prices()
	sync_status_by_stock()
