import frappe


def execute():
	"""Product images (Step 1): reviewer role, brand image sources, safe defaults.

	Runs before the new doctypes and fields are synced, so it only writes the
	settings' raw values and leaves the sources to after_migrate."""
	from ecommerce_integrations.shopify.images import ensure_setup

	ensure_setup(sources=False)
	defaults = {
		"image_trial_mode": 1,
		"images_per_product": 4,
		"image_min_size": 800,
		"image_ai_model": "gpt-5.6-luna",
		"image_ai_monthly_budget": 40,
	}
	# raw rows: the new fields aren't in the doctype yet (get_single_value refuses them)
	for field, value in defaults.items():
		current = frappe.db.sql(
			"select value from tabSingles where doctype = 'Shopify Setting' and field = %s", field
		)
		if current and current[0][0] not in (None, "", "0"):
			continue
		frappe.db.sql("delete from tabSingles where doctype = 'Shopify Setting' and field = %s", field)
		frappe.db.sql(
			"insert into tabSingles (doctype, field, value) values ('Shopify Setting', %s, %s)", (field, value)
		)
