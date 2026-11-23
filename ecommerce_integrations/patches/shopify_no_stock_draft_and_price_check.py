import frappe


def execute():
	"""Turn on "Set products to Draft when they have no stock" where the
	Shopify integration is used, and run the first full price check now
	instead of waiting for the night (it corrects prices that drifted before
	the automatic update existed). Both run in the background."""
	setting = frappe.get_doc("Shopify Setting")
	if not setting.get("enable_shopify"):
		return

	frappe.db.set_value("Shopify Setting", "Shopify Setting", "draft_when_no_stock", 1, update_modified=False)
	frappe.enqueue(
		"ecommerce_integrations.shopify.stock_status.first_run_after_migrate",
		queue="long",
		timeout=6 * 3600,
		job_name="shopify.first.run",
		enqueue_after_commit=True,
	)
