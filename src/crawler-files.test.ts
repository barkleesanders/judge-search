// Crawler + disclosure files.  Run: npm test
//
// Until 2026-09-04 the dispatcher had no case for any of these, so all three
// fell through to `htmlResponse(HTML)`. Measured against production that day:
//
//   /robots.txt    200  text/html;charset=utf-8   (87 KB of web page)
//   /sitemap.xml   200  text/html;charset=utf-8
//   /security.txt  200  text/html;charset=utf-8   (should redirect)
//
// None of that is an error anyone sees — a 200 is a 200 — which is exactly why
// it survived. Every assertion below therefore checks the CONTENT TYPE too, not
// just the status: `text/html` here is the regression.

import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { mock, test } from "node:test";
import worker from "./index.ts";
import { bodyOf } from "./source-probe.ts";

/** Read-only routes; the R2 binding is never touched, so it may stay absent. */
const env = {} as Parameters<typeof worker.fetch>[1];

const get = (path: string, host = "https://judge-search.example") =>
	worker.fetch(new Request(`${host}${path}`), env);

// Routing tests must never reach a real provider. A handler that tries throws,
// and a throw is itself proof the handler (not the catch-all) was reached.
mock.method(globalThis, "fetch", () => {
	throw new Error("crawler-files tests forbid external provider requests.");
});

const SECRET = "test-upload-secret";

/**
 * An EMPTY R2 bucket, so data routes such as /judges can render without a
 * real binding. Every member of R2Bucket is implemented, so it satisfies the
 * interface with no type assertion; reads return empty and writes throw (same
 * contract as the stub in auth.test.ts).
 */
const emptyR2: R2Bucket = {
	get: async () => null,
	head: async () => null,
	list: async () => ({
		objects: [],
		truncated: false as const,
		delimitedPrefixes: [],
	}),
	delete: async () => undefined,
	put: () => {
		throw new Error("emptyR2: put() is not stubbed — this suite tests routing");
	},
	createMultipartUpload: () => {
		throw new Error("emptyR2: createMultipartUpload() is not stubbed");
	},
	resumeMultipartUpload: () => {
		throw new Error("emptyR2: resumeMultipartUpload() is not stubbed");
	},
};

const dataEnv: Parameters<typeof worker.fetch>[1] = {
	UPLOAD_SECRET: SECRET,
	DATA: emptyR2,
};

/** The catch-all's exact signature: 404, HTML, never cached. */
const isCatchAll = (res: Response) =>
	res.status === 404 &&
	/text\/html/.test(res.headers.get("content-type") ?? "") &&
	res.headers.get("cache-control") === "no-store";

test("/robots.txt is plain text, not the homepage", async () => {
	const res = await get("/robots.txt");
	assert.equal(res.status, 200);
	assert.match(
		res.headers.get("content-type") ?? "",
		/^text\/plain/,
		"robots.txt served as HTML — it fell through to the catch-all again",
	);
	const body = await res.text();
	assert.match(body, /^User-agent: \*/m);
	assert.match(body, /^Disallow: \/api\//m);
});

test("robots.txt advertises a sitemap that actually exists", async () => {
	// A Sitemap: line pointing at a 404 is worse than none — it tells the crawler
	// to keep asking. So follow the URL it publishes rather than assuming.
	const body = await (await get("/robots.txt")).text();
	const m = body.match(/^Sitemap: (\S+)$/m);
	assert.ok(m, "robots.txt publishes no Sitemap: line");
	const res = await get(new URL(m[1]).pathname);
	assert.equal(res.status, 200, `${m[1]} is not reachable`);
	assert.match(res.headers.get("content-type") ?? "", /xml/);
});

test("/sitemap.xml is XML listing both crawlable pages", async () => {
	const res = await get("/sitemap.xml");
	assert.equal(res.status, 200);
	assert.match(
		res.headers.get("content-type") ?? "",
		/xml/,
		"sitemap served as HTML — Search Console would reject it",
	);
	const body = await res.text();
	assert.match(body, /^<\?xml version="1\.0"/);
	for (const loc of [
		"https://judge-search.example/",
		"https://judge-search.example/judges",
	]) {
		assert.ok(body.includes(`<loc>${loc}</loc>`), `sitemap is missing ${loc}`);
	}
	assert.match(body, /<lastmod>\d{4}-\d{2}-\d{2}<\/lastmod>/);
});

test("the sitemap names the host it was fetched from", async () => {
	// A sitemap that names a different origin than the one serving it is ignored.
	// This Worker has answered on more than one hostname, so the origin must come
	// from the request, never from a constant.
	const body = await (
		await get("/sitemap.xml", "https://other.example")
	).text();
	assert.ok(body.includes("<loc>https://other.example/</loc>"));
	assert.ok(
		!body.includes("judge-search.example"),
		"sitemap hardcodes a host instead of using the request origin",
	);
});

test("/security.txt redirects to the well-known path (RFC 9116)", async () => {
	const res = await get("/security.txt");
	assert.equal(
		res.status,
		301,
		"/security.txt returned a body instead of redirecting — a second copy of a disclosure policy is a copy that goes stale",
	);
	assert.equal(
		res.headers.get("location"),
		"https://judge-search.example/.well-known/security.txt",
	);
});

test("negative control: an unknown path is a 404, not the homepage", async () => {
	// Proves the three cases above are matched by their OWN routes. Until
	// 2026-12-22 the catch-all answered 200 with the homepage, so this control
	// checked for that; it now answers 404, so a crawler file that loses its
	// route goes red above on BOTH status and content type.
	const res = await get("/definitely-not-a-route");
	assert.equal(res.status, 404);
	assert.match(res.headers.get("content-type") ?? "", /text\/html/);
});

for (const path of ["/definitely-not-a-route", "/wp-admin", "/api/nope"]) {
	test(`unmatched ${path} answers 404, uncached`, async () => {
		const res = await get(path);
		assert.equal(res.status, 404, `${path} is a soft 404 again`);
		assert.match(res.headers.get("content-type") ?? "", /text\/html/);
		// Never cached: one edge-cache entry per junk URL is what this prevents.
		assert.equal(res.headers.get("cache-control"), "no-store");
	});
}

// Every page a person or crawler is meant to reach. Deep links are query
// strings on "/", so each one must still be a 200, not swept into the 404.
const PINNED_200 = [
	"/",
	"/?judge=some-judge&city=san-francisco",
	"/?q=smith",
	"/judges",
	"/robots.txt",
	"/sitemap.xml",
];

for (const path of PINNED_200) {
	test(`known route ${path} still answers 200`, async () => {
		const res = await worker.fetch(
			new Request(`https://judge-search.example${path}`),
			dataEnv,
		);
		assert.equal(res.status, 200, `${path} answered ${res.status}`);
		assert.notEqual(res.headers.get("cache-control"), "no-store");
	});
}

test("/security.txt still redirects rather than 404ing", async () => {
	const res = await get("/security.txt");
	assert.equal(res.status, 301);
});

test("a static asset missing from R2 is a 404, not the homepage", async () => {
	// The asset routes read R2 and fall through when the object is absent. That
	// used to be 200 + homepage HTML served as a "favicon"; 404 is the truth.
	const res = await worker.fetch(
		new Request("https://judge-search.example/favicon.svg"),
		dataEnv,
	);
	assert.equal(res.status, 404);
});

// ── Structural gate ────────────────────────────────────────────────────────
// The lists above pin the routes someone remembered. This one reads every
// `p === "…"` path straight out of the dispatcher and proves none of them now
// falls through to the 404 catch-all, so a route added tomorrow is covered too.

test("no route the dispatcher serves falls through to the 404", async () => {
	const src = readFileSync(new URL("./index.ts", import.meta.url), "utf8");
	const dispatch = bodyOf("async fetch(request: Request, env: Env)", src);
	const routes = [
		...dispatch.matchAll(
			/p === "([^"]+)"(?:\s*&&\s*request\.method === "(\w+)")?/g,
		),
	];
	assert.ok(
		routes.length >= 15,
		`only parsed ${routes.length} routes — the dispatch regex has drifted`,
	);

	const fellThrough: string[] = [];
	for (const [, path, method = "GET"] of routes) {
		// Static assets fall through ON PURPOSE when the R2 object is missing;
		// the test above covers that case.
		if (/^\/(favicon|og-image)\./.test(path)) continue;
		const req = new Request(`https://judge-search.example${path}`, {
			method,
			headers: { Authorization: `Bearer ${SECRET}` },
		});
		try {
			if (isCatchAll(await worker.fetch(req, dataEnv)))
				fellThrough.push(`${method} ${path}`);
		} catch {
			// Threw inside a handler: the route was reached, not the catch-all.
		}
	}
	assert.deepEqual(fellThrough, [], "dispatched route(s) now answer 404");
});
