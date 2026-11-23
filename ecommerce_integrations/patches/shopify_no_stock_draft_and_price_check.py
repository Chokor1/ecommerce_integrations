import frappe


def execute():
	"""Turn on "Set products to Draft when they have no stock" where the
	Shopify integration is used.

	Nothing else runs here: during a migrate frappe.enqueue runs the job on
	the spot (not in a worker), and patches run before new columns exist. The
	regular schedules take over once the migrate is done: the hourly Shopify
	refresh reads statuses and prices, the stock sync then drafts/reactivates
	products, and the nightly price check corrects prices."""
	if not frappe.db.get_single_value("Shopify Setting", "enable_shopify"):
		return
	frappe.db.set_value("Shopify Setting", "Shopify Setting", "draft_when_no_stock", 1, update_modified=False)
