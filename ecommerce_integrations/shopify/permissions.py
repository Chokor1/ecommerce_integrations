# Copyright (c) 2026, ISOFT and contributors
# For license information, please see LICENSE
"""What the Shopify Catalogue Manager role may see outside the catalogue page.

The role reads the sync log and the item <-> Shopify links (doctype permissions),
but only the Shopify rows: other integrations' logs stay with System Manager.
Shopify Setting is not opened to it on purpose.
"""

import frappe

from ecommerce_integrations.shopify.constants import MODULE_NAME

ROLE = "Shopify Catalogue Manager"
FULL_ROLES = ("System Manager", "Administrator")


def _limited(user=None) -> bool:
	"""True for a user who reads the log only through the Shopify role."""
	user = user or frappe.session.user
	if user == "Administrator":
		return False
	roles = set(frappe.get_roles(user))
	return ROLE in roles and not roles.intersection(FULL_ROLES)


def _condition(doctype: str, user=None) -> str:
	if not _limited(user):
		return ""
	return f"`tab{doctype}`.`integration` = {frappe.db.escape(MODULE_NAME)}"


def _allowed(doc, user=None) -> bool:
	if not _limited(user):
		return True
	return doc.get("integration") == MODULE_NAME


def log_query_conditions(user=None):
	return _condition("Ecommerce Integration Log", user)


def log_has_permission(doc, ptype=None, user=None):
	return _allowed(doc, user)


def item_query_conditions(user=None):
	return _condition("Ecommerce Item", user)


def item_has_permission(doc, ptype=None, user=None):
	return _allowed(doc, user)


def can_retry(log) -> bool:
	"""System Manager retries any log; the Shopify role only Shopify ones."""
	roles = set(frappe.get_roles())
	if roles.intersection(FULL_ROLES):
		return True
	return ROLE in roles and log.get("integration") == MODULE_NAME
