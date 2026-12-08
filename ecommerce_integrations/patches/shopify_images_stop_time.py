import frappe


def execute():
	"""Default "Stop by" for the automatic photo run (raw row: the field is
	synced after patches run)."""
	if not frappe.db.sql("select 1 from tabSingles where doctype = 'Shopify Setting' and field = 'image_auto_stop_at'"):
		frappe.db.sql("insert into tabSingles (doctype, field, value) values ('Shopify Setting', 'image_auto_stop_at', '06:00:00')")
