from frappe.custom.doctype.custom_field.custom_field import create_custom_fields


def execute():
	"""Item check "Sync to Shopify" (on for every item already there: the column
	default fills existing rows)."""
	from ecommerce_integrations.shopify.doctype.shopify_setting.shopify_setting import ITEM_SYNC_CUSTOM_FIELD

	create_custom_fields({"Item": [ITEM_SYNC_CUSTOM_FIELD]})
