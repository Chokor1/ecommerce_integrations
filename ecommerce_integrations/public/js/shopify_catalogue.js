// Shopify Catalogue — ERPNext products side by side with Shopify.
// Loaded by page/shopify_catalogue/shopify_catalogue.js (thin loader).
frappe.provide("shopify");

(function () {
	const API = "ecommerce_integrations.shopify.catalogue.";
	const esc = (v) => frappe.utils.escape_html(v == null ? "" : String(v));
	const icon = (name, size = "sm") => frappe.utils.icon(name, size);
	const num = (v) => (Number(v) || 0).toLocaleString(undefined, { maximumFractionDigits: 0 });
	const store = {
		get(key, fallback) {
			try {
				const v = localStorage.getItem(`shopify_catalogue:${key}`);
				return v == null ? fallback : JSON.parse(v);
			} catch (e) {
				return fallback;
			}
		},
		set(key, value) {
			try {
				localStorage.setItem(`shopify_catalogue:${key}`, JSON.stringify(value));
			} catch (e) {
				/* private mode */
			}
		},
	};

	// Sidebar. "To do" lanes each hold one kind of decision, with the action that
	// settles it; "Tools" are the photo workflow and the whole catalogue. Inside
	// a lane, views are chips (empty ones are left out, `always` ones stay) and
	// filters combine with them. `filters`: shown in the toolbar, `more`: behind
	// "More filters".
	const SECTIONS = [
		{
			key: "add",
			group: "todo",
			label: __("To add"),
			icon: "upload",
			filters: ["brand", "item_group", "price", "sync"],
			more: ["gender", "store", "photo"],
			views: [
				{
					key: "not_in_shopify",
					label: __("In stock, not in Shopify"),
					always: true,
					tone: "warn",
					actions: ["send", "find_images", "prices", "sync_off", "sync_on"],
					desc: __("Products with stock in the Shopify stores that are not in Shopify yet. Send creates them in Shopify, not yet on the online store."),
					empty: __("Every product with stock in the Shopify stores is in Shopify."),
				},
				{
					key: "partial",
					label: __("Missing variants"),
					tone: "warn",
					actions: ["send", "prices"],
					desc: __("In Shopify, but some variants are not. Send adds every missing variant that has a Shopify price, with or without stock."),
					empty: __("No product in Shopify is missing variants."),
				},
			],
		},
		{
			key: "publish",
			group: "todo",
			label: __("To publish"),
			icon: "view",
			filters: ["photo", "brand", "item_group"],
			more: ["gender", "store", "price", "sync"],
			views: [
				{
					key: "to_publish",
					label: __("In stock, not on the store"),
					always: true,
					tone: "warn",
					actions: ["publish_ready", "find_images", "get_publish"],
					desc: __("In Shopify with stock, but customers can't see them (Draft, or Active without the online store). Filter by photo: publish the ones that have one, let the AI find photos for the rest, then review them under Photos to review."),
					empty: __("Every product with stock is on the online store."),
				},
				{
					key: "img_review",
					label: __("Photos to review"),
					always: true,
					tone: "warn",
					photos: true,
					filters: ["brand", "item_group", "gender"],
					actions: ["approve", "reject"],
					desc: __("Photos found for each product, with the AI's match. Approve the right ones (select all, then Approve); reject the rest with a reason."),
					empty: __("No photo is waiting for review."),
				},
				{
					key: "img_ready",
					label: __("Approved photos"),
					tone: "muted",
					photos: true,
					filters: ["brand", "item_group", "gender"],
					actions: ["reject"],
					desc: __("Approved photos go to Shopify with their product: Publish it in Ready to publish. For products already in Shopify they are also sent every 15 minutes (not in trial mode)."),
					empty: __("No approved photo is waiting to be published."),
				},
				{
					key: "img_publishing",
					label: __("Photos processing"),
					tone: "muted",
					photos: true,
					filters: ["brand", "item_group", "gender"],
					actions: [],
					desc: __("Shopify was given the photo's address and is downloading it. This usually takes seconds."),
					empty: __("Shopify is not processing any photo."),
				},
				{
					key: "img_live",
					label: __("Live photos"),
					tone: "muted",
					photos: true,
					filters: ["brand", "item_group", "gender"],
					actions: [],
					desc: __("Photos Shopify has downloaded and shows on the product."),
					empty: __("No photo was published yet."),
				},
				{
					key: "img_failed",
					label: __("Failed photos"),
					tone: "bad",
					photos: true,
					filters: ["brand", "item_group", "gender"],
					actions: ["retry", "reject"],
					desc: __("Shopify refused the photo or couldn't download it after three tries. The reason is on each photo."),
					empty: __("No photo failed."),
				},
				{
					key: "img_rejected",
					label: __("Rejected photos"),
					tone: "muted",
					photos: true,
					filters: ["brand", "item_group", "gender"],
					actions: ["restore"],
					desc: __("Rejected by a person, by the technical check, or by the AI (below the minimum match in Shopify Setting), with the reason. They are never proposed again unless sent back to review."),
					empty: __("No photo was rejected."),
				},
			],
		},
		{
			key: "ready",
			group: "todo",
			label: __("Ready to publish"),
			icon: "tick",
			filters: ["brand", "item_group", "gender"],
			more: ["store", "sync"],
			views: [
				{
					key: "ready_to_publish",
					label: __("Ready to publish"),
					always: true,
					tone: "ok",
					actions: ["publish_ready"],
					desc: __("Products with everything: stock, a Shopify price for every variant, a photo (in Shopify or approved), no data to fix. Publish does the rest: creates the product in Shopify if needed, sends its approved photos and puts it on the online store."),
					empty: __("No product is complete and waiting to be published. To publish shows what each product still misses."),
				},
			],
		},
		{
			key: "takedown",
			group: "todo",
			label: __("To take down"),
			icon: "restriction",
			filters: ["brand", "item_group"],
			more: ["gender", "store", "sync"],
			views: [
				{
					key: "live_no_stock",
					label: __("On the store, no stock"),
					always: true,
					tone: "bad",
					actions: ["unpublish", "archive"],
					desc: __("Customers can see these, but the Shopify stores have no stock. Hide them from the store, or archive them in Shopify. With \"Set products to Draft when they have no stock\" on, this is done for you every hour."),
					empty: __("Every product on the store has stock."),
				},
				{
					key: "disabled_live",
					label: __("Disabled, still live"),
					tone: "bad",
					actions: ["unpublish", "archive"],
					desc: __("Disabled in ISOFT ERP but still Active in Shopify."),
					empty: __("No disabled product is still live in Shopify."),
				},
			],
		},
		{
			key: "prices",
			group: "todo",
			label: __("Prices"),
			icon: "money-coins-1",
			filters: ["stock", "shopify", "brand"],
			more: ["item_group", "gender", "store", "sync"],
			views: [
				{
					key: "missing_price",
					label: __("No Shopify price"),
					always: true,
					tone: "bad",
					actions: ["prices", "sync_off", "sync_on"],
					desc: __("Variants without a Shopify price are never sent, so they can't go live at 0. Add the price to the price list, or use Update prices if it is already there."),
					empty: __("Every product in stock or in Shopify has a Shopify price."),
				},
				{
					key: "price_diff",
					label: __("Price differs"),
					always: true,
					tone: "warn",
					actions: ["prices"],
					desc: __("Shopify shows another price than ISOFT ERP. Update prices sends the ERP price (price list + tax); this also runs every night."),
					empty: __("Every price in Shopify matches ISOFT ERP."),
				},
			],
		},
		{
			key: "data",
			group: "todo",
			label: __("Data & sync"),
			icon: "refresh",
			filters: ["stock", "brand", "item_group"],
			more: ["sync"],
			views: [
				{
					key: "needs_fix",
					label: __("Data to fix"),
					always: true,
					tone: "bad",
					actions: ["sync_off", "sync_on"],
					desc: __("Variants missing a Color, Size or other attribute value, or two variants with the same values. They can't go to Shopify until the item is fixed in ISOFT ERP; open the product to see which."),
					empty: __("Every variant has all its attribute values, and no two are the same."),
				},
				{
					key: "pending",
					label: __("Waiting to sync"),
					always: true,
					tone: "bad",
					actions: ["sync_off", "sync_on"],
					desc: __("Saves that could not reach Shopify. They are retried every 30 minutes."),
					empty: __("Nothing is waiting: every change has reached Shopify."),
				},
				{
					key: "only_shopify",
					label: __("Only in Shopify"),
					always: true,
					tone: "muted",
					filters: [],
					actions: ["import"],
					desc: __("Shopify products that are not linked to any item in ISOFT ERP. Import creates the items here."),
					empty: __("Every Shopify product is linked to an item in ISOFT ERP."),
				},
			],
		},
		{
			key: "products",
			group: "tools",
			label: __("All products"),
			icon: "list",
			filters: ["shopify", "stock", "photo", "brand"],
			more: ["price", "item_group", "gender", "store", "state", "sync"],
			views: [
				{
					key: "all",
					label: __("All products"),
					always: true,
					tone: "muted",
					actions: ["send", "publish_ready", "unpublish", "archive", "prices", "find_images", "sync_off", "sync_on"],
					desc: __("Every template and simple item in ISOFT ERP with its Shopify side. Combine the filters to find any group of products."),
					empty: __("No products here."),
				},
			],
		},
		{
			key: "ai",
			group: "tools",
			label: __("AI expenses"),
			icon: "money-coins-1",
			filters: ["month"],
			more: [],
			views: [
				{
					key: "ai_costs",
					label: __("AI expenses"),
					always: true,
					tone: "muted",
					custom: true,
					actions: [],
					desc: __("What the AI photo check costs: the month against the budget, per day, per month, and every request with the product it was for."),
					empty: __("No AI checks in this month."),
				},
			],
		},
	];
	const GROUP_LABELS = { todo: __("To do"), tools: __("Tools") };
	// a lane's badge: the views that ask for an action
	const BADGE = {
		add: ["not_in_shopify", "partial"],
		publish: ["to_publish"],
		ready: ["ready_to_publish"],
		takedown: ["live_no_stock", "disabled_live"],
		prices: ["missing_price", "price_diff"],
		data: ["needs_fix", "pending", "only_shopify"],
	};
	// Filters of product lists: [key, label when not set, [[value, label]...]]
	const FACETS = {
		shopify: [__("Any Shopify status"), [["no", __("Not in Shopify")], ["yes", __("In Shopify")], ["published", __("Published")], ["unpublished", __("Not published")], ["partly", __("Missing variants")]]],
		stock: [__("Any stock"), [["yes", __("In stock")], ["no", __("No stock")]]],
		price: [__("Any price"), [["has", __("Has a Shopify price")], ["missing", __("Missing a Shopify price")], ["differs", __("Differs in Shopify")]]],
		photo: [__("Any photo"), [["in_shopify", __("Photo in Shopify")], ["found", __("Photos found, not in Shopify yet")], ["review", __("Photos to review")], ["without", __("No photo")]]],
		state: [__("Enabled and disabled"), [["enabled", __("Enabled only")], ["disabled", __("Disabled only")]]],
	};
	const PAGE_LENGTHS = [20, 50, 100, 500];
	const BUCKETS = {};
	SECTIONS.forEach((g) => g.views.forEach((b) => (BUCKETS[b.key] = Object.assign(b, { section: g.key }))));
	// sections of the older sidebar that became filters
	const MOVED = {
		in_shopify: ["all", { shopify: "yes" }],
		img_missing: ["all", { shopify: "yes", photo: "without" }],
		not_published: ["all", { shopify: "unpublished" }],
		no_stock: ["live_no_stock", {}],
		img_get: ["to_publish", {}],
	};
	// drawn here: the desk icon set has no eye-off or archive box
	const SVG = {
		unpublish: `<svg class="icon icon-sm" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linecap="round" aria-hidden="true"><path d="M2.5 2.5l11 11"/><path d="M6.6 3.7C7.1 3.6 7.5 3.5 8 3.5c3.4 0 5.6 3.2 6 4.5-.2.6-.7 1.5-1.4 2.3M10.9 11.4c-.9.6-1.9 1.1-2.9 1.1-3.4 0-5.6-3.2-6-4.5.3-.9 1-2 2.1-2.9"/><path d="M6.6 6.6a2 2 0 0 0 2.8 2.8"/></svg>`,
		archive: `<svg class="icon icon-sm" viewBox="0 0 16 16" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linejoin="round" aria-hidden="true"><rect x="2" y="3" width="12" height="3" rx=".6"/><path d="M3 6v6.5c0 .3.2.5.5.5h9c.3 0 .5-.2.5-.5V6M6.5 8.5h3"/></svg>`,
	};
	const icon_of = (a) => SVG[a.svg] || icon(a.icon);

	const ACTIONS = {
		send: { label: __("Send to Shopify"), icon: "upload", method: "send_to_shopify", key: "item_code" },
		publish: { label: __("Publish"), icon: "view", method: "publish", key: "product_id" },
		publish_ready: { label: __("Publish"), icon: "view", method: "publish_ready_products", key: "item_code" },
		unpublish: { label: __("Hide from store"), svg: "unpublish", method: "unpublish", key: "product_id" },
		archive: { label: __("Archive"), svg: "archive", method: "archive", key: "product_id" },
		sync_off: { label: __("Don't sync to Shopify"), icon: "restriction", method: "set_shopify_sync", key: "item_code", now: true, value: 0 },
		sync_on: { label: __("Sync to Shopify"), icon: "refresh", method: "set_shopify_sync", key: "item_code", now: true, value: 1 },
		import: { label: __("Import"), icon: "arrow-down-left", method: "import_from_shopify", key: "product_id" },
		prices: { label: __("Update prices"), icon: "money-coins-1", method: "update_prices", key: "item_code" },
		find_images: { label: __("Find photos"), icon: "search", method: "find_images", key: "item_code", photos: true },
		get_publish: { label: __("Find, check & publish"), short: __("Get & publish"), icon: "upload", method: "get_and_publish_images", key: "item_code", photos: true },
		ai_check: { label: __("Check with AI"), short: __("AI"), icon: "review", method: "ai_check_images", key: "name", photos: true },
		publish_images: { label: __("Publish photos"), short: __("Publish"), icon: "upload", method: "publish_images", key: "name", photos: true },
		// instant (no background task)
		approve: { label: __("Approve"), icon: "tick", method: "approve_images", key: "name", photos: true, review: true },
		approve_ai: { label: __("Approve AI matches"), icon: "tick", method: "approve_images", key: "name", photos: true, review: true, bulk: true },
		reject: { label: __("Reject"), icon: "close", method: "reject_images", key: "name", photos: true, review: true },
		retry: { label: __("Try again"), icon: "refresh", method: "retry_images", key: "name", photos: true },
		restore: { label: __("Back to review"), icon: "arrow-up-right", method: "restore_images", key: "name", photos: true, review: true },
	};
	const REJECT_REASONS = [
		__("Wrong product"),
		__("Wrong colour"),
		__("Poor quality"),
		__("Not suitable for the shop"),
	];
	// photo history, in plain words
	const EVENT_TEXT = {
		found: __("Found on the brand's image server"),
		checked: __("Passed the technical check"),
		not_found: __("Looked up: no photo for this code"),
		approved: __("Approved"),
		rejected: __("Rejected"),
		retry_requested: __("Sent back for another try"),
		sent: __("Address given to Shopify"),
		live: __("Live in Shopify"),
		failed: __("Failed"),
		failed_will_retry: __("Shopify couldn't download it; will try again"),
		cleanup_failed: __("Couldn't remove the failed photo from Shopify"),
		source_paused: __("Brand image server paused"),
		ai_checked: __("Checked by AI"),
		ai_stopped: __("AI check stopped"),
		skipped: __("Nightly run: nothing to do"),
		product_published: __("Product published: first photo live"),
		restored: __("Sent back to review"),
		ai_failed: __("AI check failed"),
		product_publish_failed: __("Couldn't publish the product"),
	};
	// the AI's opinion on a photo, from its stored verdict
	const ai_of = (r) => {
		if (!r.ai_verdict) return null;
		try {
			const v = JSON.parse(r.ai_verdict);
			// match %: 99 = the right photo, 1 = a wrong one (older scores were the AI's certainty)
			const match = v.match != null ? v.match * 100 : v.result === "mismatch" ? 100 - (r.ai_confidence || 0) : r.ai_confidence || 0;
			return { result: v.result, match: Math.round(match), reason: v.reason };
		} catch (e) {
			return null;
		}
	};
	const ACTIVE = ["queued", "running"];
	const is_active = (job) => !!job && ACTIVE.includes(job.status);
	// "No-stock status update (120 of ~2,126)"
	const activity_text = (a, lower) => {
		const label = lower ? a.label.charAt(0).toLowerCase() + a.label.slice(1) : a.label;
		if (a.total) return `${label} (${__("{0} of {1}", [num(a.done), (a.approx ? "~" : "") + num(a.total)])})`;
		return a.done ? `${label} (${__("{0} so far", [num(a.done)])})` : label;
	};
	const JOB_VERBS = {
		send: __("Sending to Shopify"),
		publish: __("Publishing"),
		unpublish: __("Hiding from the online store"),
		publish_ready: __("Publishing"),
		archive: __("Archiving in Shopify"),
		import: __("Importing from Shopify"),
		prices: __("Updating prices"),
		find_images: __("Looking for photos"),
		get_publish: __("Getting and publishing photos"),
		ai_check: __("AI photo check"),
		publish_images: __("Publishing photos"),
	};
	const is_photos = (bucket) => !!(BUCKETS[bucket] && BUCKETS[bucket].photos);
	const is_custom = (bucket) => !!(BUCKETS[bucket] && BUCKETS[bucket].custom);
	// AI amounts are fractions of a cent: show enough digits to see them
	const usd = (v) => {
		v = Number(v) || 0;
		if (!v) return "$0";
		return "$" + v.toLocaleString(undefined, { minimumFractionDigits: v < 1 ? 4 : 2, maximumFractionDigits: v < 1 ? 4 : 2 });
	};
	const month_name = (ym) => moment(`${ym}-01`).format("MMMM YYYY");
	const last_months = () => Array.from({ length: 12 }, (x, i) => moment().startOf("month").subtract(i, "months").format("YYYY-MM"));

	shopify.Catalogue = class Catalogue {
		constructor(wrapper) {
			this.wrapper = $(wrapper);
			this.page = wrapper.page;
			this.bucket = store.get("bucket", "to_publish");
			// filters belong to their section: one set on Products never hides photos
			this.all_filters = store.get("section_filters", null);
			if (!this.all_filters) {
				const { has_price, ...old } = store.get("filters", {}) || {};
				Object.keys(old).forEach((k) => k.startsWith("ph_") && delete old[k]);
				this.all_filters = { products: Object.assign(old, has_price ? { price: "has" } : {}) };
			}
			this.views = store.get("views", {}) || {};
			this.more_open = store.get("more_filters", false);
			if (MOVED[this.bucket]) {
				const [bucket, filters] = MOVED[this.bucket];
				this.all_filters.products = Object.assign({}, this.all_filters.products, filters);
				this.bucket = bucket;
			}
			if (!BUCKETS[this.bucket]) this.bucket = "to_publish";
			this.sort = store.get("sort", "stock_desc");
			if (!/_(asc|desc)$/.test(this.sort)) this.sort = "stock_desc";
			this.page_length = PAGE_LENGTHS.includes(store.get("page_length")) ? store.get("page_length") : 50;
			this.rows = [];
			this.selected = new Set();
			this.all_matching = false;
			this.make();
			this.load_meta().then(() => this.load());
		}

		get section() {
			return BUCKETS[this.bucket].section;
		}

		get filters() {
			return this.all_filters[this.section] || (this.all_filters[this.section] = {});
		}

		// the filters that apply to the current view
		lane() {
			return SECTIONS.find((g) => g.key === this.section);
		}

		// the filters shown, and so applied, in the current view
		visible_filters() {
			const view = BUCKETS[this.bucket];
			const lane = this.lane();
			return {
				main: view.filters || lane.filters || [],
				more: view.filters ? [] : lane.more || [],
			};
		}

		filter_keys() {
			const { main, more } = this.visible_filters();
			return is_custom(this.bucket) ? [...main] : ["search", ...main, ...more];
		}

		active_filters() {
			const out = {};
			this.filter_keys().forEach((k) => {
				if (this.filters[k]) out[k] = this.filters[k];
			});
			return out;
		}

		save_filters() {
			store.set("section_filters", this.all_filters);
		}

		clear_filters() {
			this.filter_keys().forEach((k) => delete this.filters[k]);
			this.save_filters();
			this.clear_selection(true);
			this.render_tools();
			this.load();
		}

		// ------------------------------------------------------------ shell
		make() {
			// Full-screen app like Invenza: the desk header is hidden by a body class
			// that only holds on this route. v13 never calls on_page_hide and pushState
			// routing fires no hashchange, so follow the desk's own page-change event.
			const own_route = () =>
				document.body.classList.toggle("scat-page", (frappe.get_route_str() || "").startsWith("shopify-catalogue"));
			$(document).off("page-change.scat").on("page-change.scat", own_route);
			own_route();
			this.own_route = own_route;

			this.wrapper.children(".page-head, .page-body").hide();
			this.$root = $(`<div class="scat"></div>`).appendTo(this.wrapper);
			if (store.get("rail", false) || window.innerWidth < 992) this.$root.addClass("is-rail");

			this.$side = $(`
				<aside class="scat-side" aria-label="${__("Catalogue sections")}">
					<div class="scat-brand">
						<div class="scat-brand-mark" title="${__("Shopify Catalogue")}"><svg class="scat-mark" viewBox="0 0 24 24" aria-hidden="true">
								<path class="scat-mark-back" d="M10.4 2.2H5.2A2 2 0 0 0 3.2 4.2v5.2"/>
								<path d="M13.6 5H8.4a2 2 0 0 0-2 2v5.4c0 .53.21 1.04.59 1.41l5.6 5.6a2 2 0 0 0 2.82 0l5.4-5.4a2 2 0 0 0 0-2.82l-5.6-5.6A2 2 0 0 0 13.6 5z"/>
								<circle cx="10.6" cy="9.2" r="1.3"/>
							</svg></div>
						<div class="scat-brand-text">
							<div class="scat-brand-name"><span class="scat-word-a">Shopify</span><span class="scat-word-b">Catalogue</span></div>
							<div class="scat-brand-shop"></div>
						</div>
					</div>
					<nav class="scat-nav"></nav>
					<div class="scat-foot">
						<div class="scat-fresh">
							<div class="scat-fresh-text"></div>
							<button class="scat-btn is-sm is-icon is-quiet scat-refresh" title="${__("Refresh Shopify data")}"
								aria-label="${__("Refresh Shopify data")}">${icon("refresh")}</button>
						</div>
						<div class="scat-foot-row">
							<a class="scat-btn is-sm is-quiet" href="/app" title="${__("Back to ISOFT ERP")}"
								aria-label="${__("Back to ISOFT ERP")}">${icon("home")}<span class="scat-hide-rail">${__("Desk")}</span></a>
							<button class="scat-btn is-sm is-quiet scat-fullscreen" title="${__("Full screen")}"
								aria-label="${__("Full screen")}">${icon("expand")}</button>
							<button class="scat-btn is-sm is-quiet scat-rail-toggle" title="${__("Collapse sidebar")}"
								aria-label="${__("Collapse sidebar")}">${icon("sidebar-collapse")}<span class="scat-hide-rail">${__("Collapse")}</span></button>
						</div>
					</div>
				</aside>`).appendTo(this.$root);

			this.$main = $(`
				<main class="scat-main">
					<header class="scat-head">
						<div class="scat-head-text">
							<h1 class="scat-title"></h1>
							<button class="scat-desc" aria-expanded="false" title="${__("Show the whole description")}"></button>
						</div>
						<div class="scat-head-actions">
							<div class="scat-flags" role="status"></div>
							<button class="scat-btn is-sm scat-export">${icon("file")}${__("Export CSV")}</button>
							<a class="scat-btn is-sm scat-log" href="/app/ecommerce-integration-log?integration=shopify" target="_blank" rel="noopener"
								title="${__("Shopify sync log: errors and Retry")}" hidden>${icon("list")}<span class="scat-log-text">${__("Sync log")}</span></a>
							<a class="scat-btn is-sm scat-admin" target="_blank" rel="noopener">${icon("arrow-up-right")}${__("Shopify admin")}</a>
						</div>
					</header>
					<div class="scat-controls">
						<div class="scat-views" role="group" aria-label="${__("Views")}"></div>
						<div class="scat-tools"></div>
					</div>
					<div class="scat-job-slot"></div>
					<section class="scat-card">
						<div class="scat-table-wrap"><table class="scat-table"><thead></thead><tbody></tbody></table><div class="scat-grid" hidden></div><div class="scat-panel" hidden></div></div>
						<div class="scat-foot-bar"></div>
					</section>
				</main>`).appendTo(this.$root);

			this.$selbar = $(`<div class="scat-selbar" hidden role="region" aria-label="${__("Selection")}"></div>`).appendTo(this.$root);
			this.$drawer = $(`<aside class="scat-drawer" aria-hidden="true"></aside>`).appendTo(this.$root);

			this.render_nav();
			this.bind();
		}

		bind() {
			const me = this;
			this.$side.on("click", ".scat-link", function () {
				const key = $(this).attr("data-section");
				const section = SECTIONS.find((g) => g.key === key);
				// back to the view last used in that section
				const last = BUCKETS[me.views[key]] && BUCKETS[me.views[key]].section === key ? me.views[key] : null;
				me.set_bucket(last || (key === "publish" && me.meta && !me.meta.can_manage ? "img_review" : section.views[0].key));
			});
			this.$main.on("click", ".scat-view", function () {
				me.set_bucket($(this).attr("data-bucket"));
			});
			this.$main.on("click", ".scat-more", () => {
				this.more_open = !this.more_open;
				store.set("more_filters", this.more_open);
				this.render_tools();
				this.$main.find(".scat-more").trigger("focus");
			});
			this.$main.on("click", ".scat-token", function () {
				me.set_filter($(this).attr("data-filter"), "");
			});
			this.$side.on("click", ".scat-rail-toggle", () => {
				this.$root.toggleClass("is-rail");
				store.set("rail", this.$root.hasClass("is-rail"));
			});
			this.$side.on("click", ".scat-refresh", () => this.refresh_snapshot());
			this.$side.on("click", ".scat-fullscreen", () => {
				if (document.fullscreenElement) document.exitFullscreen();
				else document.documentElement.requestFullscreen().catch(() => {});
			});
			$(document).off("fullscreenchange.scat").on("fullscreenchange.scat", () => {
				const on = !!document.fullscreenElement;
				this.$side.find(".scat-fullscreen").html(icon(on ? "collapse" : "expand"))
					.attr({ title: on ? __("Exit full screen") : __("Full screen"), "aria-label": on ? __("Exit full screen") : __("Full screen") });
			});
			this.$main.on("click", ".scat-export", () => this.export_csv());
			this.$main.on("click", ".scat-desc", (e) => {
				const open = !$(e.currentTarget).hasClass("is-open");
				$(e.currentTarget).toggleClass("is-open", open).attr("aria-expanded", open);
			});
			this.$main.on("click", ".scat-flag", (e) => frappe.msgprint({ message: esc($(e.currentTarget).attr("data-text")), title: $(e.currentTarget).attr("data-title") }));
			// column sorting: a new column starts in its natural direction, a second click flips it
			this.$main.on("click", ".scat-sort", (e) => {
				const col = $(e.currentTarget).attr("data-sort");
				const [cur, dir] = this.sort.split(/_(?=asc$|desc$)/);
				const first = ["stock", "price", "variants"].includes(col) ? "desc" : "asc";
				this.sort = `${col}_${cur === col ? (dir === "asc" ? "desc" : "asc") : first}`;
				store.set("sort", this.sort);
				this.load();
			});

			this.$main.on("input", ".scat-input", frappe.utils.debounce((e) => {
				this.set_filter("search", e.target.value.trim());
			}, 350));
			this.$main.on("change", ".scat-select", (e) => {
				const key = $(e.target).attr("data-filter");
				this.set_filter(key, e.target.value);
			});
			this.$main.on("click", ".scat-clear:not(.scat-load-more)", () => this.clear_filters());

			// table
			this.$main.on("click", ".scat-size", (e) => {
				const size = Number($(e.currentTarget).attr("data-size"));
				if (!PAGE_LENGTHS.includes(size) || size === this.page_length) return;
				this.page_length = size;
				store.set("page_length", size);
				this.load();
			});
			// load the next batch when the table is scrolled near its end
			this.$main.find(".scat-table-wrap").on("scroll", (e) => {
				const el = e.currentTarget;
				if (el.scrollTop + el.clientHeight >= el.scrollHeight - 240) this.load_more();
			});
			this.$main.on("click", ".scat-load-more", () => this.load_more());
			this.$main.on("click", "tbody tr[data-key]", function (e) {
				if ($(e.target).closest(".scat-check, .scat-row-act, a").length) return;
				me.open_drawer($(this).attr("data-key"));
			});
			this.$main.on("keydown", "tbody tr[data-key]", function (e) {
				if (e.key === "Enter") me.open_drawer($(this).attr("data-key"));
			});
			this.$main.on("change", "tbody .scat-check", function () {
				const key = $(this).closest("tr").attr("data-key");
				this.checked ? me.selected.add(key) : me.selected.delete(key);
				me.all_matching = false;
				$(this).closest("tr").toggleClass("is-selected", this.checked);
				me.render_selbar();
				me.sync_head_check();
			});
			this.$main.on("change", "thead .scat-check", function () {
				me.rows.forEach((r) => (this.checked ? me.selected.add(me.key_of(r)) : me.selected.delete(me.key_of(r))));
				me.all_matching = false;
				me.render_rows();
				me.render_selbar();
			});
			this.$main.on("click", ".scat-row-act", function (e) {
				e.stopPropagation();
				const key = $(this).closest("[data-key]").attr("data-key");
				me.run_action($(this).attr("data-action"), [key]);
			});
			// photo grid
			this.$main.on("change", ".scat-icard .scat-check", function () {
				const $card = $(this).closest(".scat-icard");
				const key = $card.attr("data-key");
				this.checked ? me.selected.add(key) : me.selected.delete(key);
				me.all_matching = false;
				$card.toggleClass("is-selected", this.checked);
				me.render_selbar();
				me.sync_head_check();
			});
			this.$main.on("click", ".scat-icard", function (e) {
				if ($(e.target).closest("a, button, input, label").length) return;
				const $check = $(this).find(".scat-check");
				if ($check.length) $check.prop("checked", !$check.prop("checked")).trigger("change");
			});
			this.$main.on("change", ".scat-pgroup-all", function () {
				const $g = $(this).closest(".scat-pgroup");
				$g.find(".scat-icard").each((i, el) => {
					const key = $(el).attr("data-key");
					this.checked ? me.selected.add(key) : me.selected.delete(key);
					$(el).toggleClass("is-selected", this.checked).find(".scat-check").prop("checked", this.checked);
				});
				$g.toggleClass("is-selected", this.checked);
				me.all_matching = false;
				me.render_selbar();
				me.sync_head_check();
			});
			this.$main.on("click", ".scat-group-act", function () {
				const keys = $(this).closest(".scat-pgroup").find(".scat-icard").map((i, el) => $(el).attr("data-key")).get();
				me.run_action($(this).attr("data-action"), keys);
			});
			this.$main.on("click keydown", ".scat-months tbody tr", function (e) {
				if (e.type === "keydown" && e.key !== "Enter") return;
				const m = $(this).attr("data-month");
				me.set_filter("month", m === moment().format("YYYY-MM") ? "" : m);
			});
			this.$main.on("click", ".scat-ai-more", () => this.load_ai_costs(this.ai_rows.length));
			this.$main.on("click", ".scat-icard-prod", function () {
				me.open_drawer($(this).attr("data-product"));
			});
			this.$main.on("change", ".scat-grid-all", function () {
				me.rows.forEach((r) => (this.checked ? me.selected.add(me.key_of(r)) : me.selected.delete(me.key_of(r))));
				me.all_matching = false;
				me.render_rows();
				me.render_selbar();
			});
			this.$main.on("click", ".scat-job-stop", () => frappe.call(API + "stop_job").then(() => this.poll_job()));
			this.$main.on("click", ".scat-job-resume", () =>
				frappe.call({ method: API + "resume_job", freeze: true }).then(({ message }) => {
					this.job = message;
					this.render_job();
					this.poll_job();
				})
			);
			this.$main.on("click", ".scat-job-close", () => {
				this.job_dismissed = this.job && this.job.started_at;
				store.set("job_dismissed", this.job_dismissed);
				this.render_job();
			});
			this.$main.on("click", ".scat-job-more", () => {
				this.job_open = !this.job_open;
				this.render_job();
			});

			// selection bar
			this.$selbar.on("click", ".scat-sel-all", () => {
				this.all_matching = true;
				this.render_selbar();
			});
			this.$selbar.on("click", ".scat-sel-clear", () => this.clear_selection());
			this.$selbar.on("click", ".scat-sel-act", (e) => {
				const keys = this.all_matching ? null : [...this.selected];
				this.run_action($(e.currentTarget).attr("data-action"), keys);
			});

			// drawer
			this.$drawer.on("click", ".scat-drawer-close", () => this.close_drawer());
			this.$drawer.on("click", ".scat-drawer-act", function () {
				me.run_action($(this).attr("data-action"), [$(this).attr("data-key")]);
			});
			$(document).on("keydown.scat", (e) => {
				if (!this.$root.is(":visible")) return;
				if (e.key === "Escape" && this.$drawer.hasClass("is-open")) this.close_drawer();
				if (e.key === "/" && !$(e.target).is("input, textarea, select")) {
					e.preventDefault();
					this.$main.find(".scat-input").trigger("focus");
				}
			});

			frappe.realtime.on("shopify_catalogue_job", (job) => {
				this.job = job;
				this.render_job();
				this.load();
			});
		}

		on_show() {
			this.own_route();
			if (this.meta) this.load();
		}

		// ------------------------------------------------------------ data
		load_meta() {
			return frappe.call(API + "get_meta").then(({ message }) => {
				this.meta = message;
				this.job = message.job;
				this.snapshot = message.snapshot;
				this.activities = message.activities || [];
				this.$side.find(".scat-brand-shop").text(message.shop || __("Shopify not set up"));
				const admin = message.shop_handle
					? `https://admin.shopify.com/store/${encodeURIComponent(message.shop_handle)}/products`
					: null;
				this.$main.find(".scat-admin").toggle(!!admin).attr("href", admin);
				const errors = message.sync_errors || 0;
				this.$main.find(".scat-log").prop("hidden", !message.can_manage).toggleClass("has-errors", errors > 0)
					.find(".scat-log-text").text(errors ? __("Sync errors ({0})", [errors]) : __("Sync log"));
				if (!message.can_manage) {
					// photo reviewers only see the photo sections
					this.$root.addClass("is-reviewer");
					if (!is_photos(this.bucket)) this.bucket = "img_review";
				}
				this.render_nav();
				this.render_views();
				this.render_tools();
				this.render_fresh();
				this.render_notices();
				this.render_job();
				if (is_active(this.job)) this.poll_job();
				if (this.snapshot.refreshing) this.poll_snapshot();
			});
		}

		args(start, with_counts) {
			return {
				bucket: this.bucket,
				filters: this.active_filters(),
				start,
				sort: this.sort,
				page_length: this.page_length,
				with_counts: with_counts ? 1 : 0,
			};
		}

		// first batch (with section counts); the rest arrive through load_more()
		load() {
			if (is_custom(this.bucket)) return this.load_ai_costs();
			const token = (this.token = Math.random());
			this.loading_more = false;
			this.render_head();
			this.render_skeleton();
			return frappe
				.call({ method: API + "get_catalogue", args: this.args(0, true) })
				.then(({ message }) => {
					if (token !== this.token) return; // a newer request is on its way
					this.rows = message.rows || [];
					this.total = message.total || 0;
					this.counts = message.counts || {};
					this.nav = message.nav || {};
					this.render_counts();
					this.render_notices();
					this.render_rows();
					this.$main.find(".scat-table-wrap").scrollTop(0);
					this.render_pager();
					this.render_selbar();
					this.fill_view();
				});
		}

		has_more() {
			return this.rows.length < this.total;
		}

		load_more() {
			if (this.loading_more || !this.has_more() || !this.rows.length) return;
			const token = this.token;
			this.loading_more = true;
			this.render_pager();
			frappe
				.call({ method: API + "get_catalogue", args: this.args(this.rows.length, false) })
				.then(({ message }) => {
					if (token !== this.token) return; // the view changed meanwhile
					const more = message.rows || [];
					this.rows = this.rows.concat(more);
					if (!more.length) this.total = this.rows.length;
					this.append_rows(more);
					this.render_selbar();
				})
				.always(() => {
					if (token !== this.token) return;
					this.loading_more = false;
					this.render_pager();
					this.fill_view();
				});
		}

		// a small batch may not fill the table: keep loading until it scrolls
		fill_view() {
			const el = this.$main.find(".scat-table-wrap")[0];
			if (el && this.has_more() && el.scrollHeight <= el.clientHeight + 40) this.load_more();
		}

		set_bucket(bucket) {
			if (!BUCKETS[bucket]) return;
			this.bucket = bucket;
			store.set("bucket", bucket);
			this.views[this.section] = bucket;
			store.set("views", this.views);
			this.clear_selection(true);
			this.close_drawer();
			this.render_nav_active();
			this.render_views();
			this.render_tools();
			this.render_notices();
			this.load();
		}

		set_filter(key, value) {
			if (value) this.filters[key] = value;
			else delete this.filters[key];
			this.save_filters();
			this.clear_selection(true);
			this.render_tools(key === "search");
			this.load();
		}

		key_of(row) {
			if (is_photos(this.bucket)) return row.name;
			return this.bucket === "only_shopify" ? String(row.product_id) : row.item_code;
		}

		// ------------------------------------------------------------ render: sidebar
		render_nav() {
			const reviewer = this.meta && !this.meta.can_manage;
			const lanes = SECTIONS.filter((g) => !reviewer || g.key === "publish");
			const html = Object.keys(GROUP_LABELS)
				.map((group) => {
					const items = lanes.filter((g) => g.group === group);
					if (!items.length) return "";
					return `<div class="scat-nav-group" role="group" aria-label="${esc(GROUP_LABELS[group])}">
						${reviewer ? "" : `<div class="scat-nav-label">${esc(GROUP_LABELS[group])}</div>`}
						${items.map((g) => `
						<button class="scat-link" data-section="${g.key}" title="${esc(g.label)}">
							<span class="scat-link-icon">${g.svg || icon(g.icon)}</span>
							<span class="scat-link-label">${esc(g.label)}</span>
							<span class="scat-count" data-nav="${g.key}"></span>
						</button>`).join("")}
					</div>`;
				})
				.join("");
			this.$side.find(".scat-nav").html(html);
			this.render_nav_active();
			this.render_counts();
		}

		render_nav_active() {
			this.$side.find(".scat-link").removeClass("is-active").removeAttr("aria-current");
			this.$side.find(`.scat-link[data-section="${this.section}"]`).addClass("is-active").attr("aria-current", "page");
		}

		// lane badges: what is waiting in each, whatever filters are set
		render_counts() {
			const nav = this.nav || {};
			const reviewer = this.meta && !this.meta.can_manage;
			SECTIONS.forEach((g) => {
				// photo reviewers only handle photos: their badge counts those
				const keys = reviewer && g.key === "publish" ? ["img_review", "img_failed"] : BADGE[g.key] || [];
				const n = keys.reduce((sum, k) => sum + (nav[k] || 0), 0);
				const parts = keys.filter((k) => nav[k]).map((k) => `${BUCKETS[k].label}: ${num(nav[k])}`);
				const $link = this.$side.find(`.scat-link[data-section="${g.key}"]`);
				const text = parts.length ? `${g.label} · ${parts.join(" · ")}` : g.label;
				$link.toggleClass("has-count", !!n).attr({ title: text, "aria-label": text });
				$link.find(".scat-count").text(n ? num(n) : "").attr("class", `scat-count ${g.key === "data" ? "is-bad" : g.key === "ready" ? "is-ok" : "is-warn"}`);
			});
			this.render_views();
		}

		// quick views of the section; empty ones are left out
		render_views() {
			const reviewer = this.meta && !this.meta.can_manage;
			const counts = this.counts;
			const views = this.lane().views
				.filter((b) => !reviewer || b.photos)
				.filter((b) => b.always || b.key === this.bucket || (counts && counts[b.key]));
			this.$main.find(".scat-views").prop("hidden", views.length < 2).html(
				views
					.map((b) => {
						const on = b.key === this.bucket;
						const n = counts ? counts[b.key] || 0 : null;
						return `<button class="scat-view tone-${b.tone} ${on ? "is-on" : ""}" data-bucket="${b.key}" aria-pressed="${on}">${esc(b.label)}${
							n == null ? "" : `<span class="scat-count ${n ? "" : "is-zero"}">${num(n)}</span>`}</button>`;
					})
					.join("")
			);
			const on = this.$main.find(".scat-view.is-on")[0];
			const box = on && on.parentElement;
			if (box && box.scrollWidth > box.clientWidth) box.scrollLeft = on.offsetLeft - box.offsetLeft - 16;
		}

		render_background() {
			const others = (this.activities || []).filter((a) => a.name !== "catalogue_job");
			let $bg = this.$side.find(".scat-bg");
			if (!$bg.length) $bg = $(`<div class="scat-bg" role="status"></div>`).insertBefore(this.$side.find(".scat-fresh"));
			$bg.html(others.length ? `${icon("refresh")}<span><b>${__("In the background")}</b>${others.map((a) => esc(activity_text(a))).join("<br>")}</span>` : "").toggle(!!others.length);
			clearTimeout(this.bg_timer);
			if (others.length && !is_active(this.job)) this.bg_timer = setTimeout(() => this.poll_job(), 10000);
		}

		render_fresh() {
			this.render_background();
			const s = this.snapshot || {};
			const $t = this.$side.find(".scat-fresh-text");
			const $btn = this.$side.find(".scat-refresh");
			$btn.toggleClass("is-busy", !!s.refreshing).prop("disabled", !!s.refreshing);
			if (s.refreshing) {
				$t.html(`<b>${__("Reading Shopify…")}</b>${__("{0} products so far", [num(s.products)])}`);
			} else if (s.refreshed_at) {
				$t.html(`<b>${__("Shopify data")}</b>${esc(frappe.datetime.prettyDate(s.refreshed_at))} · ${num(s.products)} ${__("products")}`);
			} else {
				$t.html(`<b>${__("No Shopify data yet")}</b>${__("Refresh to read it")}`);
			}
		}

		// page state as small tags in the title row; a click shows the whole text
		render_notices() {
			const flags = [];
			const add = (tone, title, text) => flags.push({ tone, title, text });
			const usd = (v) => "$" + (Number(v) || 0).toFixed(v && v < 1 ? 4 : 2);
			if (this.meta && !this.meta.enabled) {
				add("warn", __("Shopify sync off"), __("The Shopify integration is disabled in Shopify Setting: you can look, but nothing can be sent."));
			}
			const img = (this.meta && this.meta.images) || {};
			if (this.meta && this.section === "publish") {
				if (!img.enabled) add("warn", __("Photos off"), __("Product photos are off. Turn on \"Find and publish product images\" in Shopify Setting to find, review and publish photos."));
				else if (img.trial) add("warn", __("Trial mode"), __("Trial mode: the automatic runs never send photos to Shopify. Publish in Ready to publish still sends a product with its approved photos."));
				if (img.enabled && !img.ai) add("warn", __("AI off"), __("AI check is off: add the OpenAI key in Shopify Setting. Until then a person reviews every photo."));
				const pending = (this.counts || {}).img_ai_pending;
				if (img.ai && img.auto_approve) add("ok", __("Auto publish ≥ {0}%", [img.min_approve]), __("Photos the AI scores at {0}% or more are approved and published without a person (not in trial mode).", [img.min_approve]));
				if (pending) add("muted", __("{0} waiting for AI", [num(pending)]), __("{0} photos are waiting for their AI score. They are scored automatically within 15 minutes, then appear under Photos to review.", [num(pending)]));
				if (img.ai && img.ai_budget && img.ai_spent >= img.ai_budget) add("bad", __("AI budget used up"), __("This month's AI budget is used up: photos wait for a person until next month or until the budget is raised."));
				else if (img.ai && img.enabled) {
					const shown = img.min_show ? " · " + __("below {0}% match is rejected", [img.min_show]) : "";
					add("ok", __("AI {0} of {1}", [usd(img.ai_spent), img.ai_budget ? usd(img.ai_budget) : "∞"]), __("AI check: {0} · {1} spent this month of {2} · {3}", [
						img.ai_model, usd(img.ai_spent), img.ai_budget ? usd(img.ai_budget) : __("no limit"),
						img.auto_approve ? __("matches of {0}% or more are approved and published automatically", [img.min_approve]) : __("a person approves every photo"),
					]) + shown);
				}
			}
			if (this.snapshot && !this.snapshot.refreshed_at && !this.snapshot.refreshing) {
				add("warn", __("Shopify data not loaded"), __("Shopify's status and publication are not loaded yet. Use the refresh button at the bottom of the sidebar."));
			}
			this.$main.find(".scat-flags").html(
				flags.map((f) => `<button class="scat-flag is-${f.tone}" data-title="${esc(f.title)}" data-text="${esc(f.text)}" title="${esc(f.text)}">${esc(f.title)}</button>`).join("")
			);
		}

		// ------------------------------------------------------------ render: head + tools
		render_head() {
			const b = BUCKETS[this.bucket];
			this.$main.find(".scat-title").text(b.label);
			this.$main.find(".scat-export").toggle(!is_photos(this.bucket) && !is_custom(this.bucket) && !!(this.meta ? this.meta.can_manage : true));
			this.$main.find(".scat-desc").text(b.desc).attr("title", b.desc).removeClass("is-open").attr("aria-expanded", "false");
			document.title = `${b.label} · ${__("Shopify Catalogue")}`;
		}

		render_tools(keep_search_focus) {
			if (!this.meta) return;
			const only = this.bucket === "only_shopify";
			const photos = is_photos(this.bucket);
			const f = this.filters;
			const choices = {
				brand: [__("Any brand"), this.meta.brands.map((v) => [v, v])],
				item_group: [__("Any group"), this.meta.item_groups.map((v) => [v, v])],
				gender: [__("Any gender"), this.meta.genders.map((v) => [v, v])],
				store: [__("All Shopify stores"), this.meta.stores.map((s) => [s.warehouse, s.name])],
				month: [__("This month"), last_months().slice(1).map((m) => [m, month_name(m)])],
				// empty = the default: only items with "Sync to Shopify" on
				sync: [__("Sync to Shopify: on"), [["off", __("Sync to Shopify: off")], ["all", __("Sync on and off")]]],
				...FACETS,
			};
			// finding photos looks at enabled products unless told otherwise
			const select = (key) => {
				const [label, options] = choices[key];
				if (!options.length) return "";
				return `<select class="scat-select ${f[key] ? "is-set" : ""}" data-filter="${key}" aria-label="${esc(label)}">
					<option value="">${esc(label)}</option>${options
						.map(([v, text]) => `<option value="${esc(v)}" ${f[key] === v ? "selected" : ""}>${esc(text)}</option>`)
						.join("")}</select>`;
			};
			const { main, more } = this.visible_filters();
			const set = more.filter((k) => f[k]);
			const text_of = (k) => (choices[k][1].find(([v]) => v === f[k]) || [])[1] || f[k];
			const html = `
				<label class="scat-search" ${is_custom(this.bucket) ? "hidden" : ""}>${icon("search")}
					<input class="scat-input" type="search" value="${esc(f.search || "")}"
						placeholder="${esc(only ? __("Search title or SKU") : __("Search name or code"))}"
						aria-label="${__("Search")}">
				</label>
				${main.map(select).join("")}
				${more.length ? `<button class="scat-btn scat-more ${this.more_open ? "is-on" : ""}" aria-expanded="${!!this.more_open}">${icon("filter")}${
					this.more_open ? __("Fewer filters") : __("More filters")}</button>` : ""}
				${this.more_open ? "" : set.map((k) => `<button class="scat-token" data-filter="${k}" title="${__("Remove this filter")}" aria-label="${esc(__("Remove filter {0}", [text_of(k)]))}">${esc(text_of(k))}${icon("close", "xs")}</button>`).join("")}
				${Object.keys(this.active_filters()).length ? `<button class="scat-clear">${__("Clear filters")}</button>` : ""}
				${more.length && this.more_open ? `<div class="scat-more-row">${more.map(select).join("")}</div>` : ""}`;
			const $tools = this.$main.find(".scat-tools");
			const caret = keep_search_focus ? $tools.find(".scat-input")[0]?.selectionStart : null;
			$tools.html(html);
			if (keep_search_focus) {
				const input = $tools.find(".scat-input")[0];
				input.focus();
				if (caret != null) input.setSelectionRange(caret, caret);
			}
		}

		// ------------------------------------------------------------ render: table
		columns() {
			if (this.bucket === "only_shopify") {
				return [
					{ label: __("Shopify product"), sort: "name" },
					{ label: __("Variants"), num: true, sort: "variants" },
					{ label: __("Shopify stock"), num: true, sort: "stock" },
					{ label: __("Status"), sort: "status" },
				];
			}
			const store = this.filters.store && (this.meta.stores.find((s) => s.warehouse === this.filters.store) || {}).name;
			return [
				{ label: __("Product"), sort: "name" },
				{ label: store ? __("Stock in {0}", [store]) : __("Stock here"), num: true, sort: "stock" },
				{ label: __("Variants in Shopify"), num: true, sort: "variants" },
				{ label: __("Shopify price"), num: true, sort: "price" },
				{ label: __("Shopify"), sort: "status" },
			];
		}

		show_grid(on) {
			this.$main.find(".scat-table").prop("hidden", on);
			this.$main.find(".scat-grid").prop("hidden", !on);
			this.$main.find(".scat-panel").prop("hidden", true);
		}

		show_panel() {
			this.$main.find(".scat-table, .scat-grid").prop("hidden", true);
			this.$main.find(".scat-panel").prop("hidden", false);
		}

		render_skeleton() {
			if (is_photos(this.bucket)) {
				this.show_grid(true);
				this.$main.find(".scat-grid").html(
					`<div class="scat-grid-cards">${Array.from({ length: 8 }, () => `<div class="scat-icard is-skel"><div class="scat-icard-img"></div><div class="scat-icard-body"><span></span><span></span></div></div>`).join("")}</div>`
				);
				return;
			}
			this.show_grid(false);
			const cols = this.columns();
			this.render_thead(cols);
			const cells = cols.map(() => `<td><span style="width:${40 + Math.round(Math.random() * 50)}%"></span></td>`).join("");
			this.$main.find("tbody").html(
				Array.from({ length: 8 }, () => `<tr class="scat-skel"><td class="scat-col-check"></td>${cells}<td></td></tr>`).join("")
			);
		}

		th(c) {
			if (!c.sort) return `<th class="${c.num ? "scat-num" : ""}">${esc(c.label)}</th>`;
			const [cur, dir] = this.sort.split(/_(?=asc$|desc$)/);
			const on = cur === c.sort;
			const aria = on ? (dir === "asc" ? "ascending" : "descending") : "none";
			return `<th class="${c.num ? "scat-num" : ""}" aria-sort="${aria}">
				<button class="scat-sort ${on ? "is-on" : ""}" data-sort="${c.sort}"
					title="${esc(__("Sort by {0}", [c.label]))}">${esc(c.label)}<span class="scat-sort-arrow">${icon(on ? (dir === "asc" ? "sort-ascending" : "sort-descending") : "sort", "xs")}</span></button></th>`;
		}

		render_thead(cols) {
			this.$main.find("thead").html(`<tr>
				<th class="scat-col-check"><input type="checkbox" class="scat-check" aria-label="${__("Select page")}"></th>
				${cols.map((c) => this.th(c)).join("")}
				<th class="scat-col-act"><span class="sr-only">${__("Actions")}</span></th></tr>`);
		}

		render_rows() {
			if (is_photos(this.bucket)) {
				this.render_grid();
				return;
			}
			this.show_grid(false);
			const cols = this.columns();
			this.render_thead(cols);
			const $body = this.$main.find("tbody");
			if (!this.rows.length) {
				const filtered = Object.keys(this.active_filters()).length;
				$body.html(`<tr><td colspan="${cols.length + 2}"><div class="scat-empty">
					<div class="scat-empty-title">${filtered ? __("No products match these filters") : __("Nothing here")}</div>
					<p>${esc(filtered ? __("Try another brand, group or store, or clear the filters.") : BUCKETS[this.bucket].empty)}</p>
					${filtered ? `<button class="scat-btn scat-clear">${__("Clear filters")}</button>` : ""}
				</div></td></tr>`);
				this.sync_head_check();
				return;
			}
			$body.html(this.rows_html(this.rows));
			this.sync_head_check();
			if (this.open_key) $body.find(`tr[data-key="${CSS.escape(this.open_key)}"]`).addClass("is-open");
		}

		rows_html(rows) {
			return rows.map((r) => (this.bucket === "only_shopify" ? this.row_shopify(r) : this.row_erp(r))).join("");
		}

		append_rows(rows) {
			if (!rows.length) return;
			if (is_photos(this.bucket)) {
				// the batch may carry on the last product's photos
				const $groups = this.$main.find(".scat-pgroups");
				const groups = this.photo_groups(rows);
				const $last = $groups.children(".scat-pgroup").last();
				if ($last.length && groups[0].product === $last.attr("data-product")) {
					const head = groups.shift();
					$last.find(".scat-grid-cards").append(head.rows.map((r) => this.photo_card(r)).join(""));
					const n = this.rows.filter((r) => r.product === head.product).length;
					$last.find(".scat-pgroup-count").text(n === 1 ? __("1 photo") : __("{0} photos", [num(n)]));
				}
				$groups.append(groups.map((g) => this.group_html(g)).join(""));
				this.sync_head_check();
				return;
			}
			this.$main.find("tbody").append(this.rows_html(rows));
			this.sync_head_check();
		}

		thumb(src) {
			return `<div class="scat-thumb">${src ? `<img src="${esc(src)}" alt="" loading="lazy">` : icon("image")}</div>`;
		}

		status_pills(r) {
			const pills = [];
			if (!r.product_id) {
				pills.push(`<span class="scat-pill is-off">${__("Not in Shopify")}</span>`);
			} else if (!r.shopify_status) {
				pills.push(`<span class="scat-pill is-off">${__("In Shopify")}</span>`);
			} else if (r.shopify_status === "draft" && (r.shopify_tags || "").includes("erp-no-stock")) {
				pills.push(`<span class="scat-pill is-off">${__("Draft · no stock")}</span>`);
			} else if (r.shopify_status === "active") {
				pills.push(
					r.published
						? `<span class="scat-pill is-ok">${__("Active")}</span>`
						: `<span class="scat-pill is-warn">${__("Not published")}</span>`
				);
			} else {
				pills.push(`<span class="scat-pill is-off">${esc(frappe.utils.to_title_case(r.shopify_status))}</span>`);
			}
			if (r.pending) pills.push(`<span class="scat-pill is-bad">${__("Waiting to sync")}</span>`);
			if (r.disabled) pills.push(`<span class="scat-pill is-bad">${__("Disabled here")}</span>`);
			if (r.needs_fix) pills.push(`<span class="scat-pill is-bad">${__("Needs data fix")}</span>`);
			pills.push(this.photo_pill(r));
			if (["to_publish", "to_add", "not_in_shopify"].includes(this.bucket) && this.is_ready(r)) pills.push(`<span class="scat-pill is-ok" title="${__("Nothing missing: it is also under Ready to publish")}">${__("Ready")}</span>`);
			if (r.shopify_sync === 0) pills.push(`<span class="scat-pill is-off" title="${__("Sync to Shopify is off for this item")}">${__("Sync off")}</span>`);

			return `<div class="scat-pills">${pills.join("")}</div>`;
		}

		price(r) {
			if (!r.min_rate && !r.max_rate) return r.unpriced ? "" : `<span class="scat-muted">—</span>`;
			const f = (v) => format_currency(v, null, 0);
			return r.min_rate === r.max_rate ? f(r.max_rate) : `${f(r.min_rate)} – ${f(r.max_rate)}`;
		}

		row_erp(r) {
			const key = r.item_code;
			const sel = this.selected.has(key) || this.all_matching;
			const meta = [r.item_code, r.brand, r.item_group, r.gender].filter(Boolean).map(esc).join(" · ");
			const stores = (r.stores || []).map((s) => `${s.store}: ${num(s.qty)}`).join("\n");
			const variants = r.has_variants
				? `${num(r.linked_variants)} / ${num(r.variants)}`
				: r.product_id ? __("Yes") : `<span class="scat-muted">${__("No")}</span>`;
			const missing = r.product_id && r.unlinked
				? `<span class="scat-sub is-warn">${r.unlinked_in_stock
					? __("{0} missing · {1} in stock", [num(r.unlinked), num(r.unlinked_in_stock)])
					: __("{0} missing", [num(r.unlinked)])}</span>`
				: "";
			const unpriced = (r.unpriced
				? `<span class="scat-sub is-bad">${r.has_variants ? __("{0} without price", [num(r.unpriced)]) : __("No price")}</span>`
				: "") + (r.price_diffs
				? `<span class="scat-sub is-warn">${r.has_variants ? __("{0} differ in Shopify", [num(r.price_diffs)]) : __("Shopify differs")}</span>`
				: "");
			// nothing can go without a Shopify price, so don't offer it
			const can_send = !r.disabled && r.missing_priced > 0;
			const admin = this.admin_url(r.product_id);
			return `<tr data-key="${esc(key)}" tabindex="0" class="${sel ? "is-selected" : ""}">
				<td class="scat-col-check"><input type="checkbox" class="scat-check" ${sel ? "checked" : ""} aria-label="${esc(__("Select {0}", [r.item_name]))}"></td>
				<td><div class="scat-prod">${this.thumb(r.image || r.shopify_image)}
					<div class="scat-prod-text"><div class="scat-prod-name">${esc(r.item_name || r.item_code)}</div>
					<div class="scat-prod-meta">${meta}</div></div></div></td>
				<td class="scat-num" title="${esc(stores)}"><span class="scat-stock ${r.stock > 0 ? "" : "is-zero"}">${num(r.stock)}</span></td>
				<td class="scat-num">${variants}${missing}</td>
				<td class="scat-num">${this.price(r)}${unpriced}</td>
				<td>${this.status_pills(r)}</td>
				<td class="scat-col-act">
					${this.row_actions(r)}
					${can_send && ["not_in_shopify", "partial", "all"].includes(this.bucket) ? `<button class="scat-btn is-sm is-icon scat-row-act" data-action="send" title="${esc(r.product_id ? __("Send {0} missing variants to Shopify", [num(r.missing_priced)]) : __("Send to Shopify"))}" aria-label="${__("Send to Shopify")}">${icon("upload")}</button>` : ""}
					${admin ? `<a class="scat-btn is-sm is-icon" href="${admin}" target="_blank" rel="noopener" title="${__("Open in Shopify")}" aria-label="${__("Open in Shopify")}">${icon("arrow-up-right")}</a>` : ""}
				</td></tr>`;
		}

		// one label for where the product's photos are
		photo_pill(r) {
			const n = (count, one, many) => (count === 1 ? one : __(many, [num(count)]));
			if (r.shopify_image || r.img_live) return `<span class="scat-pill is-ok">${__("Photo in Shopify")}</span>`;
			if (r.img_approved) return `<span class="scat-pill is-ok">${n(r.img_approved, __("1 photo approved"), "{0} photos approved")}</span>`;
			if (r.img_waiting) return `<span class="scat-pill is-warn">${n(r.img_waiting, __("1 photo to review"), "{0} photos to review")}</span>`;
			if (r.img_active) return `<span class="scat-pill is-off">${__("Photos on the way")}</span>`;
			return r.product_id || r.stock > 0 ? `<span class="scat-pill is-off">${__("No photo")}</span>` : "";
		}

		// same rule as the Ready to publish section
		is_ready(r) {
			const off_store = !r.product_id || (!!r.shopify_status && (r.shopify_status !== "active" || !r.published) && !r.unlinked_in_stock);
			return !r.disabled && r.stock > 0 && off_store && !!(r.shopify_image || r.img_live || r.img_approved)
				&& !r.unpriced && r.max_rate > 0 && !r.needs_fix && !r.pending;
		}

		// a lane's own one-click actions on a row
		row_actions(r) {
			const btn = (kind, title) => `<button class="scat-btn is-sm is-icon scat-row-act" data-action="${kind}" title="${esc(title)}" aria-label="${esc(title)}">${icon_of(ACTIONS[kind])}</button>`;
			const img = (this.meta && this.meta.images) || {};
			// only brands with an image server can get photos
			const photos = img.enabled && (img.sources || []).includes(r.brand);
			const out = [];
			if (["to_publish", "not_in_shopify"].includes(this.bucket) && photos && !r.img_active && !r.shopify_image) out.push(btn("find_images", __("Find photos")));
			if (this.bucket === "to_publish") out.push(btn("publish_ready", __("Publish")));
			if (this.bucket === "ready_to_publish") out.push(btn("publish_ready", __("Publish")));
			if (["live_no_stock", "disabled_live"].includes(this.bucket)) out.push(btn("unpublish", __("Hide from store")), btn("archive", __("Archive")));
			return out.join("");
		}

		row_shopify(r) {
			const key = String(r.product_id);
			const sel = this.selected.has(key) || this.all_matching;
			const skus = (r.skus || "").split(", ").filter(Boolean);
			const meta = [r.brand, r.item_group, skus.slice(0, 3).join(", ") + (skus.length > 3 ? "…" : "")].filter(Boolean).map(esc).join(" · ");
			const admin = this.admin_url(r.product_id);
			return `<tr data-key="${esc(key)}" tabindex="0" class="${sel ? "is-selected" : ""}">
				<td class="scat-col-check"><input type="checkbox" class="scat-check" ${sel ? "checked" : ""} aria-label="${esc(__("Select {0}", [r.item_name]))}"></td>
				<td><div class="scat-prod">${this.thumb(r.shopify_image)}
					<div class="scat-prod-text"><div class="scat-prod-name">${esc(r.item_name)}</div>
					<div class="scat-prod-meta">${meta || esc(key)}</div></div></div></td>
				<td class="scat-num">${num(r.variants)}</td>
				<td class="scat-num"><span class="scat-stock ${r.shopify_inventory > 0 ? "" : "is-zero"}">${num(r.shopify_inventory)}</span></td>
				<td>${this.status_pills(Object.assign({}, r, { product_id: key }))}</td>
				<td class="scat-col-act">
					<button class="scat-btn is-sm is-icon scat-row-act" data-action="import" title="${__("Import")}" aria-label="${__("Import")}">${icon("arrow-down-left")}</button>
					${admin ? `<a class="scat-btn is-sm is-icon" href="${admin}" target="_blank" rel="noopener" title="${__("Open in Shopify")}" aria-label="${__("Open in Shopify")}">${icon("arrow-up-right")}</a>` : ""}
				</td></tr>`;
		}

		// ------------------------------------------------------------ render: photo grid
		// ------------------------------------------------------------ AI expenses
		load_ai_costs(start) {
			const token = (this.token = Math.random());
			this.rows = [];
			this.total = 0;
			this.render_head();
			this.show_panel();
			const $panel = this.$main.find(".scat-panel");
			if (!start) $panel.html(`<div class="scat-ai"><div class="scat-skel"><span style="width:40%"></span></div></div>`);
			this.$main.find(".scat-foot-bar").empty();
			return frappe
				.call({ method: API + "get_ai_costs", args: { month: this.filters.month || null, start: start || 0 } })
				.then(({ message: d }) => {
					if (token !== this.token) return;
					if (start) {
						this.ai_rows = this.ai_rows.concat(d.rows);
					} else {
						this.ai = d;
						this.ai_rows = d.rows;
					}
					this.render_ai_costs();
				});
		}

		render_ai_costs() {
			const d = this.ai;
			const t = d.total;
			const $panel = this.$main.find(".scat-panel");
			const pct = d.budget ? Math.min(100, (t.cost / d.budget) * 100) : 0;
			const tile = (label, value, sub, extra) => `<div class="scat-kpi"><div class="scat-kpi-label">${esc(label)}</div>
				<div class="scat-kpi-value">${value}</div>${extra || ""}<div class="scat-kpi-sub">${sub}</div></div>`;
			const budget = d.budget
				? `<div class="scat-meter" role="img" aria-label="${esc(__("{0}% of the budget used", [pct.toFixed(1)]))}"><span style="width:${Math.max(pct, t.cost ? 1 : 0)}%"></span></div>`
				: "";
			const kpis = [
				tile(d.current ? __("Spent this month") : __("Spent in {0}", [month_name(d.month)]), esc(usd(t.cost)),
					d.budget ? esc(__("of {0} budget", [usd(d.budget)])) + (d.projected ? " · " + esc(__("about {0} by month end", [usd(d.projected)])) : "") : esc(__("no budget set")), budget),
				tile(__("Products checked"), esc(num(t.products)), esc(__("{0} photos · {1} requests", [num(t.photos), num(t.requests)]))),
				tile(__("Cost per product"), esc(usd(d.per_product)), esc(d.model)),
				tile(__("Decided by the AI"), esc(num(d.approved_by_ai + d.rejected_by_ai)), esc(__("{0} approved · {1} rejected", [num(d.approved_by_ai), num(d.rejected_by_ai)]))),
			].join("");

			// per day: one series, so one colour and no legend; the table below carries the numbers
			const max = Math.max(...d.daily.map((x) => x.cost), 0);
			const bars = d.daily
				.map((x, i) => {
					const h = max ? (x.cost / max) * 100 : 0;
					const day = moment(x.day);
					const tip = x.cost ? __("{0}: {1} · {2} products", [day.format("D MMM"), usd(x.cost), num(x.products)]) : __("{0}: no checks", [day.format("D MMM")]);
					return `<div class="scat-bar" tabindex="0" data-tip="${esc(tip)}" aria-label="${esc(tip)}">
						${x.cost ? `<span style="height:${Math.max(h, 2)}%"></span>` : ""}
						<em>${i === 0 || (i + 1) % 5 === 0 ? day.format("D") : ""}</em></div>`;
				})
				.join("");
			const chart = max
				? `<div class="scat-chart"><div class="scat-chart-axis"><span>${esc(usd(max))}</span><span>${esc(usd(max / 2))}</span><span>$0</span></div>
					<div class="scat-chart-plot">${bars}</div></div>`
				: `<p class="scat-muted">${__("No AI checks in this month.")}</p>`;

			const months = (d.monthly || [])
				.map((m) => `<tr class="${m.month === d.month ? "is-on" : ""}" data-month="${esc(m.month)}" tabindex="0">
					<td>${esc(month_name(m.month))}</td><td class="scat-num">${num(m.products)}</td><td class="scat-num">${num(m.photos)}</td>
					<td class="scat-num"><b>${esc(usd(m.cost))}</b></td></tr>`)
				.join("");

			const verdicts = (v) => {
				try {
					const counts = {};
					Object.values(JSON.parse(v || "{}")).forEach((r) => (counts[r] = (counts[r] || 0) + 1));
					const text = { match: __("match"), unsure: __("not sure"), mismatch: __("wrong") };
					return Object.entries(counts).map(([k, n]) => `<span class="scat-pill ${k === "match" ? "is-ok" : k === "mismatch" ? "is-bad" : "is-warn"}">${num(n)} ${esc(text[k] || k)}</span>`).join("");
				} catch (e) {
					return "";
				}
			};
			const rows = (this.ai_rows || [])
				.map((r) => `<tr>
					<td class="scat-nowrap">${esc(moment(r.at).format("D MMM, HH:mm"))}</td>
					<td><button class="scat-icard-prod" data-product="${esc(r.product)}">${esc(r.item_name || r.product)}</button>
						<div class="scat-vcode">${esc([r.product, r.brand].filter(Boolean).join(" · "))}</div></td>
					<td class="scat-num">${num(r.photos)}</td>
					<td><div class="scat-pills">${verdicts(r.verdicts)}</div></td>
					<td class="scat-num scat-muted">${num(r.input_tokens)} / ${num(r.output_tokens)}</td>
					<td class="scat-num"><b>${esc(usd(r.cost))}</b></td>
					<td class="scat-muted">${esc(r.actor_type === "Job" ? __("{0} (automatic)", [r.actor]) : r.actor)}</td>
				</tr>`)
				.join("");
			const more = this.ai_rows.length < t.requests;

			$panel.html(`<div class="scat-ai">
				<div class="scat-kpis">${kpis}</div>
				<div class="scat-ai-grid">
					<section class="scat-ai-block"><h4 class="scat-h4">${esc(__("Per day · {0}", [month_name(d.month)]))}</h4>${chart}</section>
					<section class="scat-ai-block"><h4 class="scat-h4">${__("Per month")}</h4>
						${months ? `<table class="scat-vtable scat-months"><thead><tr><th>${__("Month")}</th><th class="scat-num">${__("Products")}</th><th class="scat-num">${__("Photos")}</th><th class="scat-num">${__("Cost")}</th></tr></thead><tbody>${months}</tbody></table>`
							: `<p class="scat-muted">${__("No AI checks in the last 12 months.")}</p>`}</section>
				</div>
				<section class="scat-ai-block"><h4 class="scat-h4">${esc(__("Every AI check · {0}", [month_name(d.month)]))}</h4>
					${rows ? `<div class="scat-ai-table"><table class="scat-vtable"><thead><tr><th>${__("When")}</th><th>${__("Product")}</th><th class="scat-num">${__("Photos")}</th>
						<th>${__("AI said")}</th><th class="scat-num" title="${__("Tokens sent / received")}">${__("Tokens")}</th><th class="scat-num">${__("Cost")}</th><th>${__("Started by")}</th></tr></thead><tbody>${rows}</tbody></table></div>
						${more ? `<button class="scat-clear scat-ai-more">${__("Load 50 more")}</button>` : ""}`
						: `<p class="scat-muted">${esc(BUCKETS.ai_costs.empty)}</p>`}
				</section>
			</div>`);
			this.$main.find(".scat-foot-bar").html(`<span>${esc(__("{0} AI checks in {1}", [num(t.requests), month_name(d.month)]))}</span>`);
		}

		// photos come grouped by product: one block per product, its photos side by side
		render_grid() {
			this.show_grid(true);
			const $grid = this.$main.find(".scat-grid");
			if (!this.rows.length) {
				const filtered = Object.keys(this.active_filters()).length;
				$grid.html(`<div class="scat-empty">
					<div class="scat-empty-title">${filtered ? __("No photos match these filters") : __("Nothing here")}</div>
					<p>${esc(filtered ? __("Try another brand or group, or clear the filters.") : BUCKETS[this.bucket].empty)}</p>
					${filtered ? `<button class="scat-btn scat-clear">${__("Clear filters")}</button>` : ""}
				</div>`);
				return;
			}
			const can_select = this.photo_actions().length > 0;
			$grid.html(`
				${can_select ? `<div class="scat-grid-head"><label class="scat-toggle" title="${__("Click a photo to select it; the product name opens the product.")}"><input type="checkbox" class="scat-check scat-grid-all">${__("Select all shown")}</label></div>` : ""}
				<div class="scat-pgroups">${this.photo_groups(this.rows).map((g) => this.group_html(g)).join("")}</div>`);
			this.sync_head_check();
		}

		photo_groups(rows) {
			const groups = [];
			rows.forEach((r) => {
				const last = groups[groups.length - 1];
				if (last && last.product === r.product) last.rows.push(r);
				else groups.push({ product: r.product, rows: [r] });
			});
			return groups;
		}

		group_html(g) {
			const first = g.rows[0];
			const keys = g.rows.map((r) => r.name);
			const sel = keys.every((k) => this.selected.has(k)) || this.all_matching;
			const best = Math.max(...g.rows.map((r) => (ai_of(r) || {}).match || 0));
			const acts = this.photo_actions()
				.map((k, i) => `<button class="scat-btn is-sm ${i ? "" : "is-primary"} scat-group-act" data-action="${k}">${icon_of(ACTIONS[k])}${esc(
					g.rows.length > 1 && ["approve", "reject", "restore", "publish_images", "retry"].includes(k) ? __("{0} all", [ACTIONS[k].short || ACTIONS[k].label]) : ACTIONS[k].short || ACTIONS[k].label)}</button>`)
				.join("");
			return `<section class="scat-pgroup ${sel ? "is-selected" : ""}" data-product="${esc(g.product)}">
				<header class="scat-pgroup-head">
					${acts ? `<input type="checkbox" class="scat-check scat-pgroup-all" ${sel ? "checked" : ""} aria-label="${esc(__("Select the photos of {0}", [first.item_name]))}">` : ""}
					<div class="scat-pgroup-title">
						<button class="scat-icard-prod" data-product="${esc(g.product)}">${esc(first.item_name || g.product)}</button>
						<div class="scat-prod-meta">${[g.product, first.brand].filter(Boolean).map(esc).join(" · ")} · <span class="scat-pgroup-count">${
							(g.rows.length === 1 ? __("1 photo") : __("{0} photos", [num(g.rows.length)]))}</span>${best ? ` · ${esc(__("best AI match {0}%", [best]))}` : ""}</div>
					</div>
					${acts ? `<div class="scat-pgroup-acts">${acts}</div>` : ""}
				</header>
				<div class="scat-grid-cards">${g.rows.map((r) => this.photo_card(r)).join("")}</div>
			</section>`;
		}

		photo_actions() {
			const reviewer = this.meta && !this.meta.can_manage;
			return (BUCKETS[this.bucket].actions || []).filter((k) => (!reviewer || ACTIONS[k].review) && !ACTIONS[k].bulk);
		}

		photo_card(r) {
			const sel = this.selected.has(r.name) || this.all_matching;
			const size = r.width ? `${num(r.width)} × ${num(r.height)}` : "";
			const meta = [r.view, size].filter(Boolean).map(esc).join(" · ");
			let note = "";
			if (r.status === "Rejected") note = `<span class="scat-sub is-bad">${esc(r.reject_reason)}${r.decided_by ? ` · ${esc(r.decided_by)}` : ""}</span>`;
			else if (r.status === "Failed") note = `<span class="scat-sub is-bad">${esc(r.last_error)}</span>`;
			else if (r.status === "Approved" && r.last_error)
				note = `<span class="scat-sub is-warn">${esc(__("Will try again: {0}", [r.last_error]))}</span>`;
			else if (r.status === "Approved" && !r.shopify_product_id) note = `<span class="scat-sub">${esc(__("Goes to Shopify when the product is published (Ready to publish)"))}</span>`;
			else if (r.status === "Approved" && r.decided_by) note = `<span class="scat-sub">${esc(__("Approved by {0}", [r.decided_by]))}</span>`;
			else if (r.status === "Live" && r.live_at) note = `<span class="scat-sub">${esc(__("Live {0}", [frappe.datetime.prettyDate(r.live_at)]))}</span>`;
			const ai = ai_of(r);
			if (ai && r.status !== "Rejected") {
				const tone = ai.result === "match" ? "is-ok" : ai.result === "mismatch" ? "is-bad" : "is-warn";
				note = `<span class="scat-ai"><span class="scat-pill ${tone}">${esc(__("AI match {0}%", [ai.match]))}</span></span><span class="scat-sub">${esc(ai.reason)}</span>` + note;
			}
			const acts = this.photo_actions()
				.map((k) => `<button class="scat-btn is-sm ${k === "approve" ? "is-primary" : ""} scat-row-act" data-action="${k}" title="${esc(ACTIONS[k].label)}">${icon_of(ACTIONS[k])}${esc(ACTIONS[k].short || ACTIONS[k].label)}</button>`)
				.join("");
			return `<div class="scat-icard ${sel ? "is-selected" : ""}" data-key="${esc(r.name)}">
				<a class="scat-icard-img" href="${esc(r.source_url)}" target="_blank" rel="noopener noreferrer" title="${__("Open full size")}">
					<img src="${esc(r.thumb_url)}" alt="${esc(`${r.item_name} · ${r.view}`)}" loading="lazy" referrerpolicy="no-referrer"></a>
				${acts ? `<label class="scat-icard-check" title="${__("Select")}"><input type="checkbox" class="scat-check" ${sel ? "checked" : ""} aria-label="${esc(__("Select {0}", [`${r.item_name} · ${r.view}`]))}"></label>` : ""}
				<div class="scat-icard-body">
					<div class="scat-icard-view">${meta}</div>
					${note}
				</div>
				${acts ? `<div class="scat-icard-acts">${acts}</div>` : ""}
			</div>`;
		}

		admin_url(product_id) {
			if (!product_id || !this.meta || !this.meta.shop_handle) return null;
			return `https://admin.shopify.com/store/${encodeURIComponent(this.meta.shop_handle)}/products/${encodeURIComponent(product_id)}`;
		}

		render_pager() {
			const shown = Math.min(this.rows.length, this.total);
			let status = "";
			if (this.loading_more) status = `<span class="scat-loading">${icon("refresh")}${__("Loading more…")}</span>`;
			else if (this.has_more())
				status = `<button class="scat-clear scat-load-more">${__("Load {0} more", [num(Math.min(this.page_length, this.total - shown))])}</button>`;
			this.$main.find(".scat-foot-bar").html(`
				<span>${this.total ? __("{0}–{1} of {2}", [num(1), num(shown), num(this.total)]) : __("0 of 0")}</span>
				${status}
				<span class="scat-spacer"></span>
				<span class="scat-size-label" id="scat-size-label">${__("Load per scroll")}</span>
				<div class="scat-seg" role="group" aria-labelledby="scat-size-label">${PAGE_LENGTHS.map(
					(n) => `<button class="scat-size ${n === this.page_length ? "is-on" : ""}" data-size="${n}"
						aria-pressed="${n === this.page_length}">${n}</button>`
				).join("")}</div>`);
		}

		sync_head_check() {
			const $head = this.$main.find(is_photos(this.bucket) ? ".scat-grid-all" : "thead .scat-check");
			const keys = this.rows.map((r) => this.key_of(r));
			const n = keys.filter((k) => this.selected.has(k)).length;
			$head.prop("checked", this.all_matching || (keys.length && n === keys.length));
			$head.prop("indeterminate", !this.all_matching && n > 0 && n < keys.length);
		}

		// ------------------------------------------------------------ selection + actions
		clear_selection(silent) {
			this.selected.clear();
			this.all_matching = false;
			if (!silent) this.render_rows();
			this.render_selbar();
		}

		render_selbar() {
			const price_sync = this.meta && this.meta.price_sync && this.meta.price_sync.enabled;
			const reviewer = this.meta && !this.meta.can_manage;
			const actions = (BUCKETS[this.bucket].actions || [])
				.filter((k) => k !== "prices" || price_sync)
				.filter((k) => this.offers(k))
				.filter((k) => k !== "approve_ai" || (this.meta.images && this.meta.images.ai))
				.filter((k) => !reviewer || ACTIONS[k].review)
				.map((k) => [k, ACTIONS[k]]);
			const n = this.all_matching ? this.total : this.selected.size;
			this.$root.toggleClass("has-selection", !!n);
			if (!n) {
				this.$selbar.attr("hidden", true).empty();
				return;
			}
			const page_full = !this.all_matching && this.rows.length && this.rows.every((r) => this.selected.has(this.key_of(r)));
			const offer_all = page_full && this.total > this.rows.length;
			this.$selbar.removeAttr("hidden").html(`
				<span class="scat-selbar-text">${this.all_matching ? __("All <b>{0}</b> in this view", [num(n)]) : __("<b>{0}</b> selected", [num(n)])}</span>
				${offer_all ? `<button class="scat-link-btn scat-sel-all">${__("Select all {0}", [num(this.total)])}</button>` : ""}
				${actions
					.map(([k, a], i) => `<button class="scat-btn ${i ? "" : "is-primary"} scat-sel-act" data-action="${k}">${icon_of(a)}${esc(a.label)}</button>`)
					.join("")}
				<button class="scat-btn scat-sel-clear">${__("Clear")}</button>`);
		}

		// in "All products" some actions only make sense for part of the list
		offers(kind) {
			const photos = !!(this.meta.images && this.meta.images.enabled);
			if (["find_images", "get_publish"].includes(kind) && !photos) return false;
			if (kind === "get_publish" && this.meta.images.trial) return false;
			const sync = (this.filters || {}).sync;
			if (kind === "sync_on") return sync === "off" || sync === "all";
			if (kind === "sync_off") return sync !== "off";
			if (this.bucket !== "all") return true;
			const f = this.filters;
			if (kind === "find_images") return !this.all_matching || f.photo === "without";
			if (["publish", "publish_ready", "unpublish", "archive"].includes(kind)) return !this.all_matching || (!!f.shopify && f.shopify !== "no");
			return true;
		}

		run_action(kind, keys) {
			const action = ACTIONS[kind];
			if (!action) return;
			if (action.photos) {
				this.run_photo_action(kind, keys);
				return;
			}
			// prices are worked out and stored even with the integration off; they
			// reach Shopify once it is on
			if (kind !== "prices" && !action.now && this.meta && !this.meta.enabled) {
				frappe.msgprint(__("The Shopify integration is disabled in Shopify Setting."));
				return;
			}
			if (is_active(this.job) && !action.now) {
				frappe.msgprint(__("Another task is still running. Wait for it to finish or stop it."));
				return;
			}
			let args = {};
			let count = keys ? keys.length : this.total;
			if (keys) {
				if (action.key === "product_id" && this.bucket !== "only_shopify") {
					// rows are keyed by item; Publish works on Shopify products
					const ids = keys
						.map((k) => (this.rows.find((r) => r.item_code === k) || {}).product_id || (this.detail && this.detail.item.name === k && this.detail.product_id))
						.filter(Boolean);
					if (!ids.length) {
						frappe.msgprint(__("None of the selected products is in Shopify."));
						return;
					}
					args[`${action.key}s`] = JSON.stringify(ids);
					count = ids.length;
				} else {
					args[action.key === "item_code" ? "item_codes" : "product_ids"] = JSON.stringify(keys);
				}
			} else {
				args = { bucket: this.bucket, filters: JSON.stringify(this.active_filters()) };
			}

			if (kind === "prices") {
				this.preview_prices(args);
				return;
			}
			if (action.now) {
				const n = count === 1 ? __("1 product") : __("{0} products", [num(count)]);
				const msg = action.value
					? __("Turn \"Sync to Shopify\" back on for {0}?", [n]) + "<br><br>" + __("They can be sent to Shopify again (Send, or saving the item).")
					: __("Turn \"Sync to Shopify\" off for {0}?", [n]) + "<br><br>" +
						__("They are never created in Shopify and leave these lists (filter \"Sync to Shopify: off\" shows them). Their waiting retries stop. Products already in Shopify stay in step. You can change it on the item too.");
				frappe.confirm(msg, () =>
					frappe.call({ method: API + action.method, args: Object.assign(args, { value: action.value }), freeze: true }).then(({ message }) => {
						frappe.show_alert({ message: __("{0}: {1} changed", [action.label, num(message.done)]), indicator: "green" });
						this.clear_selection(true);
						this.load();
					})
				);
				return;
			}
			const what = count === 1 ? __("1 product") : __("{0} products", [num(count)]);
			// one product: done right away instead of waiting in the queue
			const one = keys && keys.length === 1 && ["publish", "publish_ready", "unpublish", "archive"].includes(kind)
				? (action.key === "product_id" ? JSON.parse(args.product_ids)[0] : keys[0]) : null;
			const messages = {
				send: __("Send {0} to Shopify?", [what]) + "<br><br>" +
					(this.meta.new_products_active
						? __("New products are created Active but not published to the online store; use Publish when they are ready.")
						: __("New products are created as Draft; use Publish when they are ready.")) +
					"<br>" + __("Variants without a Shopify price are left out."),
				publish: __("Set {0} Active and publish them to the online store?", [what]),
				publish_ready: __("Publish {0}?", [what]) + "<br><br>" +
					__("Products not in Shopify yet are created first, their approved photos are sent, then they go on the online store. Products without a Shopify price are skipped."),
				unpublish: __("Hide {0} from the online store?", [what]) + "<br><br>" +
					__("They stay in Shopify as they are, with stock and prices still kept up to date. Publish puts them back."),
				archive: __("Archive {0} in Shopify?", [what]) + "<br><br>" +
					__("They leave the online store and every other sales channel, but Shopify keeps their details, photos and history. Publish brings them back."),
				import: __("Import {0} from Shopify into ERPNext as items?", [what]),
			};
			if (one) {
				frappe.confirm(messages[kind], () =>
					frappe.call({ method: API + "run_now", args: { kind, target: one }, freeze: true, freeze_message: __("{0}…", [JOB_VERBS[kind]]) })
						.then(({ message: r }) => {
							frappe.show_alert({ message: esc(r.note || action.label), indicator: r.ok ? "green" : "orange" }, 7);
							this.close_drawer();
							this.load();
						})
				);
				return;
			}
			frappe.confirm(messages[kind], () => this.start_job(action, args));
		}

		run_photo_action(kind, keys) {
			const action = ACTIONS[kind];
			const img = this.meta.images || {};
			if (!img.enabled) {
				frappe.msgprint(__("Product photos are off. Turn on \"Product images\" in Shopify Setting first."));
				return;
			}
			const args = keys
				? { [action.key === "name" ? "names" : "item_codes"]: JSON.stringify(keys) }
				: { bucket: this.bucket, filters: JSON.stringify(this.active_filters()) };
			const count = keys ? keys.length : this.total;
			const photos = count === 1 ? __("1 photo") : __("{0} photos", [num(count)]);
			const products = count === 1 ? __("1 product") : __("{0} products", [num(count)]);

			const now = (extra) =>
				frappe.call({ method: API + action.method, args: Object.assign(args, extra || {}), freeze: true }).then(({ message }) => {
					frappe.show_alert({ message: __("{0}: {1}", [action.label, num(message.done)]), indicator: "green" });
					this.clear_selection(true);
					if (this.open_key && this.$drawer.hasClass("is-open") && !is_photos(this.bucket)) this.open_drawer(this.open_key);
					this.load();
				});

			if (kind === "approve" || kind === "retry" || kind === "restore") return now();
			if (kind === "approve_ai") {
				if (!img.ai) return frappe.msgprint(__("Add the OpenAI key in Shopify Setting first."));
				frappe.confirm(__("Approve the photos the AI rated a sure match, out of {0}? The others stay here.", [photos]), () => now({ ai_matches: 1 }));
				return;
			}
			if (kind === "reject") {
				const other = __("Other");
				const d = new frappe.ui.Dialog({
					title: __("Reject {0}", [photos]),
					fields: [
						{ fieldtype: "Select", fieldname: "why", label: __("Reason"), options: ["", ...REJECT_REASONS, other].join("\n"), reqd: 1 },
						{ fieldtype: "Data", fieldname: "other", label: __("Say why"), depends_on: `eval:doc.why==${JSON.stringify(other)}` },
					],
					primary_action_label: __("Reject"),
					primary_action: (v) => {
						const reason = v.why === other ? (v.other || "").trim() : v.why;
						if (!reason) return frappe.msgprint(__("Say why the photo is rejected."));
						d.hide();
						now({ reason });
					},
				});
				d.show();
				return;
			}
			if (is_active(this.job)) {
				frappe.msgprint(__("Another task is still running. Wait for it to finish or stop it."));
				return;
			}
			if (kind === "ai_check") {
				frappe.confirm(
					__("Ask the AI about {0}?", [photos]) + "<br><br>" + __("One request per product; about $0.0002 per photo with {0}.", [esc(img.ai_model)]),
					() => this.start_job(action, args)
				);
				return;
			}
			if (kind === "get_publish") {
				if (img.trial) return frappe.msgprint(__("Trial mode is on in Shopify Setting: use Find photos, or turn trial mode off to publish."));
				if (!this.meta.enabled) return frappe.msgprint(__("The Shopify integration is disabled in Shopify Setting."));
				frappe.confirm(
					__("Find, check and publish photos for {0}?", [products]) + "<br><br>" +
					(img.ai ? __("Photos the AI is sure about are approved and sent to Shopify; clear mismatches are rejected; the rest wait in To review.")
						: __("Without the AI check nothing is approved automatically: new photos wait in To review, already approved ones are sent."))
					+ "<br>" + __("Only products already in Shopify get photos published."),
					() => this.start_job(action, args)
				);
				return;
			}
			if (kind === "publish_images") {
				if (img.trial) return frappe.msgprint(__("Trial mode is on in Shopify Setting: photos are not published."));
				if (!this.meta.enabled) return frappe.msgprint(__("The Shopify integration is disabled in Shopify Setting."));
				frappe.confirm(
					__("Send {0} to Shopify?", [photos]) + "<br><br>" + __("Shopify is given each photo's address and downloads it itself; nothing is stored in ISOFT ERP."),
					() => this.start_job(action, args)
				);
				return;
			}
			// find_images
			const brands = (img.sources || []).join(", ") || __("none");
			frappe.confirm(
				__("Look up photos for {0}?", [products]) + "<br><br>" +
				__("Brands with an image server: {0}. Up to {1} photos per product.", [esc(brands), num(img.per_product)]) + " " +
				(img.ai ? (img.auto_approve ? __("The AI checks each one; sure matches are approved, the rest wait for review.") : __("The AI gives its opinion on each one; a person approves.")) : __("Each one waits for review.")) +
				"<br>" + __("Nothing is sent to Shopify."),
				() => this.start_job(action, args)
			);
		}

		start_job(action, args) {
			frappe.call({ method: API + action.method, args, freeze: true }).then(({ message }) => {
				this.job = message;
				this.job_dismissed = null;
				this.job_open = false;
				this.clear_selection();
				this.render_job();
				this.poll_job();
			});
		}

		preview_prices(args) {
			frappe
				.call({ method: API + "preview_prices", args, freeze: true, freeze_message: __("Working out the prices…") })
				.then(({ message: p }) => {
					const f = (v) => format_currency(v, null, 0);
					const rows = p.sample
						.map((r) => `<tr><td><div class="scat-vlabel">${esc(r.item_name || r.item_code)}</div><div class="scat-vcode">${esc(r.item_code)}${r.in_shopify ? "" : " · " + __("not in Shopify")}</div></td>
							<td class="scat-num">${r.old ? f(r.old) : `<span class="scat-muted">${__("none")}</span>`}</td>
							<td class="scat-num"><b>${f(r.new)}</b></td></tr>`)
						.join("");
					const body = `
						<div class="scat-dialog">
							<p>${__("Price list <b>{0}</b> valid today, plus each item's tax, rounded to whole units.", [esc(p.price_list)])}</p>
							<div class="scat-facts">
								<div class="scat-fact"><span>${__("Will change")}</span><b>${num(p.change)}</b></div>
								<div class="scat-fact"><span>${__("Of those, in Shopify")}</span><b>${num(p.change_in_shopify)}</b></div>
								<div class="scat-fact"><span>${__("Already right")}</span><b>${num(p.unchanged)}</b></div>
							</div>
							${p.shopify_only ? `<p>${__("{0} of them only need Shopify corrected: ISOFT ERP already has the right price.", [num(p.shopify_only)])}</p>` : ""}
							${p.no_price ? `<p class="scat-sub is-warn">${__("{0} items have no price valid today in the price list and are left as they are.", [num(p.no_price)])}</p>` : ""}
							${rows ? `<h4 class="scat-h4">${__("Biggest changes")}</h4>
								<table class="scat-vtable"><thead><tr><th>${__("Item")}</th><th class="scat-num">${__("Now (ERP or Shopify)")}</th><th class="scat-num">${__("New")}</th></tr></thead>
								<tbody>${rows}</tbody></table>` : ""}
						</div>`;
					const d = new frappe.ui.Dialog({
						title: __("Update prices from the price list"),
						size: "large",
						fields: [{ fieldtype: "HTML", fieldname: "body", options: body }],
						primary_action_label: p.change ? __("Update {0} prices", [num(p.change)]) : __("Close"),
						primary_action: () => {
							d.hide();
							if (p.change) this.start_job(ACTIONS.prices, args);
						},
					});
					d.show();
				});
		}

		// ------------------------------------------------------------ job strip
		poll_job() {
			clearTimeout(this.job_timer);
			frappe.call({ method: API + "get_status", args: {} }).then(({ message }) => {
				const was_running = is_active(this.job);
				this.job = message.job;
				this.snapshot = message.snapshot;
				this.activities = message.activities || [];
				this.render_job();
				this.render_fresh();
				if (is_active(this.job)) {
					this.job_timer = setTimeout(() => this.poll_job(), 2500);
				} else if (was_running) {
					this.load();
				}
			});
		}

		render_job() {
			const job = this.job;
			const $slot = this.$main.find(".scat-job-slot");
			const dismissed = this.job_dismissed || store.get("job_dismissed", null);
			const stale = job && !is_active(job) && job.finished_at
				&& frappe.datetime.get_diff(frappe.datetime.now_datetime(), job.finished_at) >= 1; // over a day old
			if (!job || (!is_active(job) && (dismissed === job.started_at || stale))) {
				$slot.empty();
				return;
			}
			const running = is_active(job);
			const queued = job.status === "queued";
			const pct = job.total ? Math.round((job.done / job.total) * 100) : 0;
			const parts = [__("{0} done", [num(job.ok)])];
			if (job.partial) parts.push(__("{0} with variants left out", [num(job.partial)]));
			if (job.skipped) parts.push(__("{0} skipped", [num(job.skipped)]));
			if (job.failed) parts.push(__("{0} failed", [num(job.failed)]));
			// a queued job says what is still running ahead of it on its queue
			const ahead = (this.activities || []).filter((a) => a.name !== "catalogue_job" && a.queue === job.queue);
			const head = queued
				? `<b>${esc(JOB_VERBS[job.kind])}</b> · ${num(job.total)} ${job.kind === "publish_images" ? __("photos") : __("products")} · ${ahead.length
					? esc(__("Waiting for: {0}", [ahead.map((a) => activity_text(a, true)).join(__(", then "))]))
					: __("Starting…")}`
				: running
				? `<b>${esc(JOB_VERBS[job.kind])}</b> · ${__("{0} of {1}", [num(job.done), num(job.total)])}`
				: job.status === "finished"
				? `<b>${esc(JOB_VERBS[job.kind])}: ${__("finished")}</b>`
				: `<b>${esc(JOB_VERBS[job.kind])}: ${__("stopped after {0} of {1}", [num(job.done), num(job.total)])}</b>`;
			const problems = job.problems || [];
			$slot.html(`
				<div class="scat-job ${running ? "" : job.status === "finished" ? "is-done" : "is-stopped"}" role="status">
					<div class="scat-job-row">
						<div class="scat-job-text">${head}${queued ? "" : " · " + parts.join(" · ")}
							${job.stopped_reason ? `<div class="scat-sub is-warn">${esc(job.stopped_reason)}</div>` : ""}
							${running && !queued && job.current ? `<div class="scat-sub">${esc(job.current)}</div>` : ""}</div>
						${problems.length ? `<button class="scat-btn is-sm is-quiet scat-job-more">${this.job_open ? __("Hide details") : __("Details ({0})", [num(problems.length)])}</button>` : ""}
						${!running && job.status === "stopped" && (job.next || 0) < job.total && this.meta.can_manage
							? `<button class="scat-btn is-sm is-primary scat-job-resume">${__("Resume ({0} left)", [num(job.total - (job.next || 0))])}</button>` : ""}
						${running ? `<button class="scat-btn is-sm scat-job-stop">${__("Stop")}</button>`
							: `<button class="scat-btn is-sm is-icon is-quiet scat-job-close" aria-label="${__("Dismiss")}">${icon("close")}</button>`}
					</div>
					<div class="scat-job-bar"><span style="width:${pct}%"></span></div>
					${this.job_open && problems.length ? `<ul class="scat-job-problems">${problems
						.slice()
						.reverse()
						.map((p) => `<li><span class="scat-pcode">${esc(p.target)}</span><span class="${p.outcome === "failed" ? "scat-sub is-bad" : p.outcome === "partial" ? "scat-sub is-warn" : "scat-sub"}">${esc(p.note)}</span></li>`)
						.join("")}</ul>` : ""}
				</div>`);
		}

		// ------------------------------------------------------------ snapshot refresh
		refresh_snapshot() {
			frappe.call(API + "start_refresh").then(({ message }) => {
				this.snapshot = Object.assign({}, message, { refreshing: true });
				this.render_fresh();
				this.poll_snapshot();
			});
		}

		poll_snapshot() {
			clearTimeout(this.snap_timer);
			this.snap_timer = setTimeout(() => {
				frappe.call(API + "get_status").then(({ message }) => {
					this.snapshot = message.snapshot;
					this.render_fresh();
					if (this.snapshot.refreshing) this.poll_snapshot();
					else {
						this.render_notices();
						this.load();
					}
				});
			}, 3000);
		}

		// ------------------------------------------------------------ export
		export_csv() {
			const params = new URLSearchParams({ bucket: this.bucket, filters: JSON.stringify(this.active_filters()) });
			window.open(`/api/method/${API}export_catalogue?${params.toString()}`);
		}

		// ------------------------------------------------------------ drawer
		open_drawer(key) {
			this.open_key = key;
			this.$main.find("tbody tr").removeClass("is-open");
			this.$main.find(`tbody tr[data-key="${CSS.escape(key)}"]`).addClass("is-open");
			this.$drawer.addClass("is-open").attr("aria-hidden", "false");

			if (this.bucket === "only_shopify") {
				const r = this.rows.find((x) => String(x.product_id) === key) || {};
				this.render_drawer_shopify(r);
				return;
			}
			this.$drawer.html(`<div class="scat-drawer-body"><div class="scat-skel"><span style="width:60%"></span></div></div>`);
			frappe.call({ method: API + "get_product_detail", args: { item_code: key } }).then(({ message }) => {
				if (this.open_key !== key) return;
				this.detail = message;
				this.render_drawer(message, this.rows.find((r) => r.item_code === key) || {});
			});
		}

		close_drawer() {
			this.open_key = null;
			this.$drawer.removeClass("is-open").attr("aria-hidden", "true");
			this.$main.find("tbody tr").removeClass("is-open");
		}

		drawer_head(src, title, sub) {
			return `<div class="scat-drawer-head">${this.thumb(src)}
				<div class="scat-drawer-title"><h3>${esc(title)}</h3><div>${sub}</div></div>
				<button class="scat-btn is-sm is-icon is-quiet scat-drawer-close" aria-label="${__("Close")}">${icon("close")}</button></div>`;
		}

		render_drawer(d, row) {
			const item = d.item;
			const sp = d.shopify;
			const variants = d.variants || [];
			const stock = variants.reduce((a, v) => a + (v.disabled ? 0 : v.stock), 0);
			const linked = variants.filter((v) => v.in_shopify).length;
			const stores = {};
			variants.forEach((v) => (v.stores || []).forEach((s) => (stores[s.store] = (stores[s.store] || 0) + (v.disabled ? 0 : s.qty))));
			const status = sp
				? `${frappe.utils.to_title_case(sp.status || "")}${sp.published ? "" : " · " + __("not published")}`
				: d.product_id ? __("In Shopify") : __("Not in Shopify");
			const admin = this.admin_url(d.product_id);
			const sendable = variants.filter((v) => !v.disabled && !v.in_shopify && v.price > 0).length;
			const can_send = !item.disabled && sendable > 0;
			const send_label = d.product_id ? __("Send {0} missing to Shopify", [num(sendable)]) : __("Send to Shopify");
			const can_publish = d.product_id && sp && (sp.status !== "active" || !sp.published) && !item.disabled;

			this.$drawer.html(`
				${this.drawer_head(item.image || (sp && sp.image), item.item_name, [esc(item.name), esc(item.brand), esc(item.item_group)].filter(Boolean).join(" · "))}
				<div class="scat-drawer-body">
					<div class="scat-facts">
						<div class="scat-fact"><span>${__("Stock here")}</span><b>${num(stock)}</b></div>
						<div class="scat-fact"><span>${__("Variants in Shopify")}</span><b>${num(linked)} / ${num(variants.length)}</b></div>
						<div class="scat-fact"><span>${__("Shopify")}</span><b title="${esc(status)}">${esc(status)}</b></div>
					</div>
					${Object.keys(stores).length ? `<div><h4 class="scat-h4">${__("Stock per Shopify store")}</h4><div class="scat-stores">${Object.entries(stores)
						.map(([s, q]) => `<span class="scat-store ${q > 0 ? "" : "is-zero"}">${esc(s)}<b>${num(q)}</b></span>`)
						.join("")}</div></div>` : ""}
					<div><h4 class="scat-h4">${item.has_variants ? __("Variants") : __("Item")}</h4>
						<table class="scat-vtable"><thead><tr>
							<th>${__("Variant")}</th><th class="scat-num">${__("Stock")}</th><th class="scat-num">${__("Price")}</th><th class="scat-num">${__("In Shopify")}</th>
						</tr></thead><tbody>${variants
							.map((v) => `<tr class="${v.disabled ? "is-disabled" : ""}">
								<td><div class="scat-vlabel">${esc(v.label)}</div><div class="scat-vcode">${esc(v.item_code)}${v.disabled ? " · " + __("disabled") : ""}</div>
									${v.problem ? `<div class="scat-sub is-bad">${esc(v.problem)}</div>` : ""}
									${v.pending ? `<div class="scat-sub is-bad">${esc(v.pending)}</div>` : ""}</td>
								<td class="scat-num" title="${esc((v.stores || []).map((s) => `${s.store}: ${num(s.qty)}`).join("\n"))}">${num(v.stock)}</td>
								<td class="scat-num">${v.price > 0 ? format_currency(v.price, null, 0) : `<span class="scat-sub is-bad">${__("None")}</span>`}</td>
								<td class="scat-num">${!v.in_shopify ? `<span class="scat-cross">${__("No")}</span>`
									: v.shopify_price == null ? `<span class="scat-tick">${__("Yes")}</span>`
									: Math.abs(v.shopify_price - v.price) >= 1 ? `<span class="scat-sub is-warn" title="${esc(__("Shopify shows another price"))}">${format_currency(v.shopify_price, null, 0)}</span>`
									: `<span class="scat-tick">${format_currency(v.shopify_price, null, 0)}</span>`}</td>
							</tr>`)
							.join("")}</tbody></table>
					</div>
					${this.drawer_photos(d)}
				</div>
				<div class="scat-drawer-actions">
					${this.meta.can_manage && this.meta.images && this.meta.images.enabled
						? `<button class="scat-btn scat-drawer-act" data-action="find_images" data-key="${esc(item.name)}">${icon("search")}${__("Find photos")}</button>
							${this.meta.images.trial || !d.product_id ? "" : `<button class="scat-btn scat-drawer-act" data-action="get_publish" data-key="${esc(item.name)}">${icon("upload")}${__("Get & publish")}</button>`}` : ""}
					${can_send ? `<button class="scat-btn is-primary scat-drawer-act" data-action="send" data-key="${esc(item.name)}">${icon("upload")}${esc(send_label)}</button>` : ""}
					${can_publish ? `<button class="scat-btn ${can_send ? "" : "is-primary"} scat-drawer-act" data-action="publish_ready" data-key="${esc(item.name)}">${icon("view")}${__("Publish")}</button>` : ""}
					${this.meta.price_sync && this.meta.price_sync.enabled ? `<button class="scat-btn scat-drawer-act" data-action="prices" data-key="${esc(item.name)}">${icon("money-coins-1")}${__("Update prices")}</button>` : ""}
					<a class="scat-btn" href="/app/item/${encodeURIComponent(item.name)}">${icon("edit")}${__("Open item")}</a>
					${admin ? `<a class="scat-btn" href="${admin}" target="_blank" rel="noopener">${icon("arrow-up-right")}${__("Open in Shopify")}</a>` : ""}
				</div>`);
		}

		drawer_photos(d) {
			const photos = d.images || [];
			const events = d.image_events || [];
			if (!photos.length && !events.length) return "";
			const pill = { Live: "is-ok", Publishing: "is-warn", Approved: "is-ok", Checked: "is-warn", Failed: "is-bad", Rejected: "is-off", Removed: "is-off" };
			const label = { Checked: __("To review"), Publishing: __("Shopify processing") };
			const strip = photos
				.map((p) => `<a class="scat-dphoto" href="${esc(p.source_url)}" target="_blank" rel="noopener noreferrer"
					title="${esc([p.view, p.reject_reason || p.last_error].filter(Boolean).join(" · "))}">
					<img src="${esc(p.thumb_url)}" alt="" loading="lazy" referrerpolicy="no-referrer">
					<span class="scat-pill ${pill[p.status] || "is-off"}">${esc(label[p.status] || __(p.status))}</span></a>`)
				.join("");
			const history = events
				.map((e) => {
					let extra = "";
					try {
						const x = JSON.parse(e.details || "{}");
						extra = x.reason || x.error || (e.event === "ai_checked" && x.photos ? __("{0} photos · {1}", [x.photos, x.model]) : "");
					} catch (err) {
						/* plain text */
					}
					return `<li><span class="scat-hist-when">${esc(frappe.datetime.prettyDate(e.at))}</span>
						<span>${esc(EVENT_TEXT[e.event] || e.event)}${extra ? ` · <span class="scat-muted">${esc(extra)}</span>` : ""}
						<span class="scat-muted">· ${esc(e.actor)}${e.actor_type === "Job" ? " " + __("(automatic)") : ""}</span></span></li>`;
				})
				.join("");
			return `<div><h4 class="scat-h4">${__("Photos")}</h4>
				${strip ? `<div class="scat-dphotos">${strip}</div>` : `<p class="scat-muted" style="margin:0">${__("No photos found yet.")}</p>`}
				${history ? `<h4 class="scat-h4" style="margin-top:14px">${__("Photo history")}</h4><ul class="scat-hist">${history}</ul>` : ""}</div>`;
		}

		render_drawer_shopify(r) {
			const key = String(r.product_id);
			const admin = this.admin_url(key);
			const skus = (r.skus || "").split(", ").filter(Boolean);
			this.$drawer.html(`
				${this.drawer_head(r.shopify_image, r.item_name, [esc(r.brand), esc(r.item_group), esc(key)].filter(Boolean).join(" · "))}
				<div class="scat-drawer-body">
					<div class="scat-facts">
						<div class="scat-fact"><span>${__("Variants")}</span><b>${num(r.variants)}</b></div>
						<div class="scat-fact"><span>${__("Shopify stock")}</span><b>${num(r.shopify_inventory)}</b></div>
						<div class="scat-fact"><span>${__("Status")}</span><b>${esc(frappe.utils.to_title_case(r.shopify_status || ""))}${r.published ? "" : " · " + __("not published")}</b></div>
					</div>
					<div><h4 class="scat-h4">${__("SKUs")}</h4><div class="scat-stores">${skus.length
						? skus.map((s) => `<span class="scat-store">${esc(s)}</span>`).join("")
						: `<span class="scat-muted">${__("No SKUs in Shopify")}</span>`}</div></div>
					<p class="scat-muted" style="margin:0">${__("Import creates ERPNext items for this product and links them, so stock and prices are sent from ERPNext afterwards.")}</p>
				</div>
				<div class="scat-drawer-actions">
					<button class="scat-btn is-primary scat-drawer-act" data-action="import" data-key="${esc(key)}">${icon("arrow-down-left")}${__("Import")}</button>
					${admin ? `<a class="scat-btn" href="${admin}" target="_blank" rel="noopener">${icon("arrow-up-right")}${__("Open in Shopify")}</a>` : ""}
				</div>`);
		}
	};
})();
