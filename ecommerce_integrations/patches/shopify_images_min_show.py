import frappe


def execute():
	"""Default minimum AI match for review (raw row: synced after patches)."""
	if not frappe.db.sql("select 1 from tabSingles where doctype = 'Shopify Setting' and field = 'image_ai_min_show'"):
		frappe.db.sql("insert into tabSingles (doctype, field, value) values ('Shopify Setting', 'image_ai_min_show', '50')")
