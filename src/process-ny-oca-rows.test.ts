// NY OCA import: every row is read, and only NYC counties are published.
// Run: npm test
//
// Two faults in handleProcessNyOca(), both measured before the fix:
//
//   1. A row was only read when a newline followed it, so a file without a
//      final newline lost its last row. 10 Kings rows for one judge answered
//      409 with new_judges 0; the same file with the newline answered 200
//      with 10 cases.
//   2. The county column was only recognised as `county_name`, and when it
//      was missing the NYC filter was skipped silently. 10 Kings rows and 12
//      Erie rows under the header `county` were published as 22 New York City
//      cases; under `county_name` the same rows gave 10 and filtered 12.
//
// This suite holds the import to:
//
//   - the last row counts with or without a final newline (LF or CRLF)
//   - a multi-byte character split across chunks is decoded whole
//   - county_name, county, court_county and arraignment_county all filter
//   - no county column and no all=true -> 422, headers named, nothing written
//   - no county column with all=true   -> every county imported, on purpose
//
// Every test runs against an in-memory R2 stub; nothing here touches a real
// bucket or a deployed Worker.

import assert from "node:assert/strict";
import { mock, test } from "node:test";
import worker from "./index.ts";

const SECRET = "test-upload-secret";
const STORED_KEY = "courts/new-york.json";
const CSV_KEY = "ny-oca/test.csv";

mock.method(globalThis, "fetch", () => {
	throw new Error("process-ny-oca tests forbid external provider requests.");
});

type Env = Parameters<typeof worker.fetch>[1];

/** Splits `bytes` into chunks of `size` bytes (the last may be shorter). */
function chunked(bytes: Uint8Array, size: number): ReadableStream<Uint8Array> {
	let at = 0;
	return new ReadableStream<Uint8Array>({
		pull(controller) {
			if (at >= bytes.length) {
				controller.close();
				return;
			}
			controller.enqueue(bytes.slice(at, at + size));
			at += size;
		},
	});
}

/**
 * In-memory R2 bucket holding strings. Records every put() it receives.
 * `chunkSize` makes get() bodies arrive in chunks of that many bytes, so a
 * row (or a character) can be split across reads the way a real stream is.
 */
function memoryR2(initial: Record<string, string>, chunkSize?: number) {
	const store = new Map<string, string>(Object.entries(initial));
	const puts: string[] = [];
	const objectFor = (key: string, text: string) => ({
		key,
		size: text.length,
		get body() {
			const bytes = new TextEncoder().encode(text);
			return chunkSize ? chunked(bytes, chunkSize) : new Response(text).body;
		},
		text: async () => text,
		json: async () => JSON.parse(text),
		arrayBuffer: async () => new TextEncoder().encode(text).buffer,
	});
	const bucket = {
		get: async (key: string) => {
			const text = store.get(key);
			return text === undefined ? null : objectFor(key, text);
		},
		head: async () => null,
		list: async () => ({
			objects: [],
			truncated: false as const,
			delimitedPrefixes: [],
		}),
		delete: async () => undefined,
		put: async (key: string, value: unknown) => {
			if (typeof value !== "string")
				throw new Error("memoryR2: put() only takes strings in this suite");
			puts.push(key);
			store.set(key, value);
			return null;
		},
		createMultipartUpload: () => {
			throw new Error("memoryR2: createMultipartUpload() is not stubbed");
		},
		resumeMultipartUpload: () => {
			throw new Error("memoryR2: resumeMultipartUpload() is not stubbed");
		},
	};
	return { bucket: bucket as unknown as R2Bucket, store, puts };
}

const REST =
	"court_name,warrant_ordered_btw_arraign_and_dispo,rearrest,remanded_to_jail_at_arraign";

/** Header with the county column under `countyHeader` (or none at all). */
function header(countyHeader: string | null): string {
	return countyHeader
		? `judge_name,${countyHeader},${REST}`
		: `judge_name,${REST}`;
}

/** `n` rows for `judge` in `county` (null: the header has no county). */
function rows(judge: string, county: string | null, n: number): string[] {
	const row =
		county === null
			? `${judge},Criminal Court,N,No Arrest,N`
			: `${judge},${county},${county} County Criminal Court,N,No Arrest,N`;
	return Array.from({ length: n }, () => row);
}

/** Joins lines with `eol`, ending with one only when `finalEol` is set. */
function file(lines: string[], eol = "\n", finalEol = true): string {
	const body = lines.join(eol);
	return finalEol ? `${body}${eol}` : body;
}

/** A previously published courts/new-york.json with the given total. */
function storedCity(totalCases: number): string {
	return JSON.stringify({
		city: "New York",
		state: "New York",
		judges: [
			{
				id: "nyoca-old-judge",
				name: "Judge Old Judge",
				city: "New York",
				state: "New York",
				court: "Kings County Criminal Court",
				total_cases: totalCases,
				fta_count: 3,
				rearrest_count: 2,
				revocation_count: 1,
				source: "NY OCA Pretrial Release Data (Judiciary Law § 216(5))",
			},
		],
		source: "NY OCA",
		last_updated: "2026-01-01T00:00:00.000Z",
		last_fresh_data: "2026-01-01T00:00:00.000Z",
		is_stale: false,
		total_cases: totalCases,
		total_fta: 3,
		total_rearrests: 2,
		total_revocations: 1,
	});
}

async function runImport(r2: R2Bucket, query = ""): Promise<Response> {
	const env: Env = { DATA: r2, UPLOAD_SECRET: SECRET };
	return worker.fetch(
		new Request(
			`https://judge-search.example/api/process-ny-oca?key=${CSV_KEY}${query}`,
			{ headers: { Authorization: `Bearer ${SECRET}` } },
		),
		env,
	);
}

type Summary = {
	processed: number;
	filtered_non_nyc: number;
	total_cases: number;
};

// ── Fault 1: the last row ──

test("the last row counts when the file has no final newline", async () => {
	const kings = rows("JOHN DOE", "Kings", 10);
	const text = file([header("county_name"), ...kings], "\n", false);
	assert.equal(text.endsWith("\n"), false);
	const r2 = memoryR2({ [CSV_KEY]: text });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const body = (await res.json()) as Summary;
	assert.equal(body.processed, 10);
	assert.equal(body.total_cases, 10);
	assert.deepEqual(r2.puts, [STORED_KEY]);
	const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
	assert.equal(saved.total_cases, 10);
	assert.equal(saved.judges[0].name, "Judge John Doe");
});

test("the same file with a final newline gives the same result", async () => {
	const text = file([header("county_name"), ...rows("JOHN DOE", "Kings", 10)]);
	const r2 = memoryR2({ [CSV_KEY]: text });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const body = (await res.json()) as Summary;
	assert.equal(body.processed, 10);
	assert.equal(body.total_cases, 10);
});

test("a CRLF file without a final line break keeps its last row", async () => {
	const kings = rows("JOHN DOE", "Kings", 10);
	const text = file([header("county_name"), ...kings], "\r\n", false);
	const r2 = memoryR2({ [CSV_KEY]: text });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const body = (await res.json()) as Summary;
	assert.equal(body.total_cases, 10);
	const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
	assert.equal(saved.judges[0].court, "Kings County Criminal Court");
});

test("the last row counts when it arrives in its own small chunks", async () => {
	const kings = rows("JOHN DOE", "Kings", 10);
	const text = file([header("county_name"), ...kings], "\n", false);
	const r2 = memoryR2({ [CSV_KEY]: text }, 5);
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const body = (await res.json()) as Summary;
	assert.equal(body.total_cases, 10);
});

test("a multi-byte character split across chunks at the end is kept whole", async () => {
	// The judge name is the last column, so the file ends on "É" (two bytes
	// in UTF-8) with no newline. One-byte chunks split every multi-byte
	// character across reads, including the last one, which sits in the row
	// that used to be dropped.
	const lines = ["county_name,court_name,judge_name"];
	for (let i = 0; i < 10; i++)
		lines.push("Kings,Kings County Criminal Court,JOSÉ RUIZ JOSÉ");
	const text = file(lines, "\n", false);
	const r2 = memoryR2({ [CSV_KEY]: text }, 1);
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const body = (await res.json()) as Summary & { unique_judges: number };
	assert.equal(body.unique_judges, 1);
	assert.equal(body.total_cases, 10);
	const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
	assert.equal(saved.judges[0].name, "Judge José Ruiz José");
	assert.equal(saved.judges[0].name.includes("\ufffd"), false);
});

test("a header with no final newline and no rows is still refused", async () => {
	const r2 = memoryR2({ [CSV_KEY]: header("county_name") });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 409);
	assert.deepEqual(r2.puts, []);
});

// ── Fault 2: the county column ──

for (const countyHeader of [
	"county_name",
	"county",
	"court_county",
	"arraignment_county",
]) {
	test(`a "${countyHeader}" column filters out non-NYC counties`, async () => {
		const text = file([
			header(countyHeader),
			...rows("JOHN DOE", "Kings", 10),
			...rows("JANE ROE", "Erie", 12),
		]);
		const r2 = memoryR2({ [CSV_KEY]: text });
		const res = await runImport(r2.bucket);
		assert.equal(res.status, 200);
		const body = (await res.json()) as Summary;
		assert.equal(body.processed, 22);
		assert.equal(body.filtered_non_nyc, 12);
		assert.equal(body.total_cases, 10);
		const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
		assert.equal(saved.total_cases, 10);
		assert.deepEqual(
			saved.judges.map((j: { name: string }) => j.name),
			["Judge John Doe"],
		);
	});
}

test("the county header is matched regardless of case and spacing", async () => {
	const text = file([
		`judge_name, County ,${REST}`,
		...rows("JOHN DOE", "Kings", 10),
		...rows("JANE ROE", "Erie", 12),
	]);
	const r2 = memoryR2({ [CSV_KEY]: text });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const body = (await res.json()) as Summary;
	assert.equal(body.filtered_non_nyc, 12);
	assert.equal(body.total_cases, 10);
});

test("no county column answers 422, names the headers and writes nothing", async () => {
	const before = storedCity(500);
	const text = file([
		header(null),
		...rows("JOHN DOE", null, 10),
		...rows("JANE ROE", null, 12),
	]);
	const r2 = memoryR2({ [STORED_KEY]: before, [CSV_KEY]: text });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 422);
	assert.match(res.headers.get("content-type") ?? "", /application\/json/);
	const body = (await res.json()) as { error: string; headers_seen: string[] };
	assert.match(body.error, /county column not found/);
	assert.deepEqual(body.headers_seen, [
		"judge_name",
		"court_name",
		"warrant_ordered_btw_arraign_and_dispo",
		"rearrest",
		"remanded_to_jail_at_arraign",
	]);
	assert.deepEqual(r2.puts, [], "stored file was rewritten");
	assert.equal(r2.store.get(STORED_KEY), before);
});

test("no county column is refused even when the header is the whole file", async () => {
	const r2 = memoryR2({ [CSV_KEY]: header(null) });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 422);
	const body = (await res.json()) as { headers_seen: string[] };
	assert.equal(body.headers_seen[0], "judge_name");
	assert.deepEqual(r2.puts, []);
	assert.equal(r2.store.has(STORED_KEY), false);
});

test("no county column with all=true imports every row on purpose", async () => {
	const text = file([
		header(null),
		...rows("JOHN DOE", null, 10),
		...rows("JANE ROE", null, 12),
	]);
	const r2 = memoryR2({ [CSV_KEY]: text });
	const res = await runImport(r2.bucket, "&all=true");
	assert.equal(res.status, 200);
	const body = (await res.json()) as Summary;
	assert.equal(body.filtered_non_nyc, 0);
	assert.equal(body.total_cases, 22);
	assert.deepEqual(r2.puts, [STORED_KEY]);
});
