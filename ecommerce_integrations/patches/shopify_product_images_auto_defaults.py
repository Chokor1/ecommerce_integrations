import frappe


def execute():
	"""Defaults for the automatic photo run and the AI threshold (raw rows:
	patches run before the new fields are synced)."""
	defaults = {
		"image_ai_min_confidence": 85,
		"image_auto_in_stock": 1,
		"image_auto_enabled": 1,
		"image_auto_in_shopify": 1,
		"image_auto_without_photo": 1,
		"image_auto_limit": 200,
	}
	for field, value in defaults.items():
		if frappe.db.sql("select 1 from tabSingles where doctype = 'Shopify Setting' and field = %s", field):
			continue
		frappe.db.sql("insert into tabSingles (doctype, field, value) values ('Shopify Setting', %s, %s)", (field, value))
