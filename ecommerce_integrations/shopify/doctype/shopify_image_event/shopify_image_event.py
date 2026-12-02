# Copyright (c) 2026, Frappe and contributors
# For license information, please see LICENSE

import frappe
from frappe import _
from frappe.model.document import Document


class ShopifyImageEvent(Document):
	"""Append-only history of every product image action. Written only by
	shopify/images.py; rows are never changed or deleted, by anyone."""

	def validate(self):
		if not self.is_new():
			frappe.throw(_("Image history can't be changed."))

	def on_trash(self):
		frappe.throw(_("Image history can't be deleted."))
