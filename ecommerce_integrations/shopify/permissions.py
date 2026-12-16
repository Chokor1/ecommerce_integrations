# Copyright (c) 2026, ISOFT and contributors
# For license information, please see LICENSE
"""What the Shopify Catalogue Manager role may see outside the catalogue page.

The role reads the sync log and the item <-> Shopify links (doctype permissions),
but only the Shopify rows: other integrations' logs stay with System Manager.
Shopify Setting is not opened to it on purpose.
"""

from contextlib import contextmanager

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


@contextmanager
def as_administrator():
	"""Full rights for work done while a person waits (a web request).

	frappe.set_user() points session.sid at the user name and empties session.data.
	Switching back with set_user(user) alone leaves that emptied session, and the
	request saves it under the real sid: the person's next page then fails with
	"User None not found" (404) until they log in again. Put sid, data and
	form_dict back exactly as they were."""
	session, form_dict = frappe.local.session, frappe.local.form_dict
	user, sid, data = session.user, session.sid, session.data
	frappe.set_user("Administrator")
	try:
		yield user
	finally:
		frappe.set_user(user)
		session.sid, session.data = sid, data
		frappe.local.form_dict = form_dict
