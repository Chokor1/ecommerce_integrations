"""What the Shopify background tasks are doing right now.

Each long task (stock sync, no-stock status update, reading Shopify, price
updates, the nightly price check, Catalogue actions) reports its progress
here, so the Shopify Catalogue page can say what a queued job is waiting
for: "Waiting for: no-stock status update (120 of ~2,100)".

Kept in one Redis hash, one entry per task. An entry whose task stopped
reporting for STALE_AFTER seconds (worker killed, restart) is ignored.
"""

import time

import frappe

KEY = "shopify_catalogue:activity"
STALE_AFTER = 15 * 60
EVERY = 25  # write progress every N items, not on each one


def start(name: str, label: str, total=None, approx=False, queue="long") -> None:
	_write(
		name,
		{"label": label, "done": 0, "total": total, "approx": approx, "queue": queue, "started": time.time()},
	)


def progress(name: str, done: int, total=None, force=False) -> None:
	"""Report progress; only every EVERY items unless `force`."""
	if not force and done % EVERY:
		return
	entry = _read(name)
	if entry is None:
		return
	entry["done"] = done
	if total is not None:
		entry["total"] = total
	_write(name, entry)


def finish(name: str) -> None:
	try:
		frappe.cache().hdel(KEY, name)
	except Exception:
		pass


def current() -> list:
	"""Running tasks, oldest first."""
	try:
		entries = frappe.cache().hgetall(KEY) or {}
	except Exception:
		return []
	now = time.time()
	out = []
	for name, entry in entries.items():
		name = frappe.safe_decode(name)
		if not isinstance(entry, dict) or now - entry.get("beat", 0) > STALE_AFTER:
			finish(name)
			continue
		out.append(dict(entry, name=name))
	return sorted(out, key=lambda e: e.get("started", 0))


def _read(name):
	try:
		return frappe.cache().hget(KEY, name)
	except Exception:
		return None


def _write(name, entry) -> None:
	entry["beat"] = time.time()
	try:
		frappe.cache().hset(KEY, name, entry)
	except Exception:
		pass  # progress is a nicety: never fail the task for it


class Tracker:
	"""with Tracker("stock_status", _("No-stock status update"), total=n) as t:
	        for i, x in enumerate(items, 1): ...; t.step(i)"""

	def __init__(self, name, label, total=None, approx=False, queue="long"):
		self.name, self.label, self.total, self.approx, self.queue = name, label, total, approx, queue

	def __enter__(self):
		start(self.name, self.label, self.total, self.approx, self.queue)
		return self

	def step(self, done, total=None, force=False):
		progress(self.name, done, total, force)

	def __exit__(self, *exc):
		finish(self.name)
		return False
