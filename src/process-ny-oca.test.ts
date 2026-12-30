// NY OCA import publish guard.  Run: npm test
//
// Until this guard existed, /api/process-ny-oca ALWAYS wrote
// courts/new-york.json. A source CSV with only a header row, or one where no
// judge reached 10 cases, replaced good published data with `judges: []` and
// `total_cases: 0` and answered 200 — and the daily cron called the same
// handler, so it could happen with nobody watching. seedCity() already refused
// that for every other city; this suite holds the NY import to the same rule:
//
//   - no judges                         -> 409, nothing written
//   - fewer than half the stored cases  -> 409, nothing written
//   - first import with >= 1 judge      -> 200, written
//   - normal refresh (>= half)          -> 200, written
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

/** In-memory R2 bucket holding strings. Records every put() it receives. */
function memoryR2(initial: Record<string, string>) {
	const store = new Map<string, string>(Object.entries(initial));
	const puts: string[] = [];
	const objectFor = (key: string, text: string) => ({
		key,
		size: text.length,
		get body() {
			return new Response(text).body;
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

const HEADER =
	"judge_name,county_name,court_name,warrant_ordered_btw_arraign_and_dispo,rearrest,remanded_to_jail_at_arraign";

/** A CSV with `count` NYC (Kings County) cases for each named judge. */
function csv(cases: Record<string, number>): string {
	const lines = [HEADER];
	for (const [name, n] of Object.entries(cases))
		for (let i = 0; i < n; i++)
			lines.push(`${name},Kings,Kings County Criminal Court,N,No Arrest,N`);
	return `${lines.join("\n")}\n`;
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

async function runImport(r2: R2Bucket): Promise<Response> {
	const env: Env = { DATA: r2, UPLOAD_SECRET: SECRET };
	return worker.fetch(
		new Request(
			`https://judge-search.example/api/process-ny-oca?key=${CSV_KEY}`,
			{ headers: { Authorization: `Bearer ${SECRET}` } },
		),
		env,
	);
}

type Refusal = {
	error: string;
	old_total_cases: number | null;
	new_total_cases: number;
};

test("header-only CSV does not wipe published NY data", async () => {
	const before = storedCity(500);
	const r2 = memoryR2({ [STORED_KEY]: before, [CSV_KEY]: `${HEADER}\n` });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 409);
	assert.match(res.headers.get("content-type") ?? "", /application\/json/);
	const body = (await res.json()) as Refusal;
	assert.equal(body.old_total_cases, 500);
	assert.equal(body.new_total_cases, 0);
	assert.match(body.error, /no judges/);
	assert.deepEqual(r2.puts, [], "stored file was rewritten");
	assert.equal(r2.store.get(STORED_KEY), before);
});

test("no judge reaching 10 cases does not wipe published NY data", async () => {
	const before = storedCity(500);
	const r2 = memoryR2({
		[STORED_KEY]: before,
		[CSV_KEY]: csv({ "JOHN DOE": 9, "JANE ROE": 3 }),
	});
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 409);
	const body = (await res.json()) as Refusal;
	assert.equal(body.old_total_cases, 500);
	assert.equal(body.new_total_cases, 0);
	assert.deepEqual(r2.puts, []);
	assert.equal(r2.store.get(STORED_KEY), before);
});

test("a result under half the stored total_cases is refused", async () => {
	const before = storedCity(100);
	const r2 = memoryR2({
		[STORED_KEY]: before,
		[CSV_KEY]: csv({ "JOHN DOE": 49 }),
	});
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 409);
	const body = (await res.json()) as Refusal;
	assert.equal(body.old_total_cases, 100);
	assert.equal(body.new_total_cases, 49);
	assert.match(body.error, /fewer than half/);
	assert.deepEqual(r2.puts, []);
	assert.equal(r2.store.get(STORED_KEY), before);
});

test("a refresh at exactly half the stored total is still written", async () => {
	const r2 = memoryR2({
		[STORED_KEY]: storedCity(100),
		[CSV_KEY]: csv({ "JOHN DOE": 50 }),
	});
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	assert.deepEqual(r2.puts, [STORED_KEY]);
	const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
	assert.equal(saved.total_cases, 50);
});

test("a normal refresh replaces the stored data", async () => {
	const r2 = memoryR2({
		[STORED_KEY]: storedCity(100),
		[CSV_KEY]: csv({ "JOHN DOE": 70, "JANE ROE": 40 }),
	});
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const body = (await res.json()) as { total_cases: number };
	assert.equal(body.total_cases, 110);
	assert.deepEqual(r2.puts, [STORED_KEY]);
	const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
	assert.equal(saved.total_cases, 110);
	assert.equal(saved.judges.length, 2);
	assert.equal(saved.judges[0].name, "Judge John Doe");
});

test("a first import with one judge is written", async () => {
	const r2 = memoryR2({ [CSV_KEY]: csv({ "JOHN DOE": 10 }) });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	assert.deepEqual(r2.puts, [STORED_KEY]);
	const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
	assert.equal(saved.total_cases, 10);
	assert.equal(saved.judges.length, 1);
});

test("a first import with no judges writes nothing", async () => {
	const r2 = memoryR2({ [CSV_KEY]: `${HEADER}\n` });
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 409);
	const body = (await res.json()) as Refusal;
	assert.equal(body.old_total_cases, null);
	assert.equal(body.new_total_cases, 0);
	assert.deepEqual(r2.puts, []);
	assert.equal(r2.store.has(STORED_KEY), false);
});

test("an unreadable stored file is repaired by a good import", async () => {
	const r2 = memoryR2({
		[STORED_KEY]: "not json",
		[CSV_KEY]: csv({ "JOHN DOE": 12 }),
	});
	const res = await runImport(r2.bucket);
	assert.equal(res.status, 200);
	const saved = JSON.parse(r2.store.get(STORED_KEY) ?? "{}");
	assert.equal(saved.total_cases, 12);
});
