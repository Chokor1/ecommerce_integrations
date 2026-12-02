# Copyright (c) 2026, Frappe and contributors
# For license information, please see LICENSE

from frappe.model.document import Document


class ShopifyProductImage(Document):
	"""One candidate photo for a product: found, checked, reviewed and published by shopify/images.py. Never edited by hand."""
