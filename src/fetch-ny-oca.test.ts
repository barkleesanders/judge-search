// Local NY OCA scraper, NYC-only filter.  Run: npm test
//
// scrapers/fetch-ny-oca.mjs documents that a default run keeps only New York
// City judges (Bronx/Kings/New York/Queens/Richmond) and that --all-counties
// keeps the rest of the state. Until this suite existed its COUNTY_FIELDS
// listed county, court_county and arraignment_county but not county_name, the
// column the Worker's own importer (handleProcessNyOca in src/index.ts) reads
// from the same OCA file. On such a file the script printed
// "county: missing (ok)" and counted every county in the state, Erie included,
// as New York City.
//
// Each test runs the script as a child process on a small temporary CSV, in a
// temporary working directory (the script writes scrapers/.tmp-<slug>.json
// under its cwd). No test passes --upload, so nothing leaves the machine.

import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import {
	existsSync,
	mkdirSync,
	mkdtempSync,
	readFileSync,
	rmSync,
	writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const SCRIPT = fileURLToPath(
	new URL("../scrapers/fetch-ny-oca.mjs", import.meta.url),
);

type CityData = {
	total_cases: number;
	judges: { name: string; total_cases: number }[];
};

/** 12 Erie rows then 12 Kings rows, under the given county header. */
function csv(countyHeader: string | null): string {
	const header = [
		"judge_name",
		...(countyHeader ? [countyHeader] : []),
		"court_name",
		"warrant_ordered_btw_arraign_and_dispo",
		"rearrest",
		"remanded_to_jail_at_arraign",
	].join(",");
	const row = (judge: string, county: string, court: string) => {
		const cells = [judge, court, "N", "No Arrest", "N"];
		if (countyHeader) cells.splice(1, 0, county);
		return cells.join(",");
	};
	const lines = [header];
	for (let i = 0; i < 12; i++)
		lines.push(row("JANE ERIE", "Erie", "Buffalo City Court"));
	for (let i = 0; i < 12; i++)
		lines.push(row("JOHN KINGS", "Kings", "Kings County Criminal Court"));
	return `${lines.join("\n")}\n`;
}

/** Runs the script in a fresh temporary directory and cleans it up after. */
function run(csvText: string, args: string[] = []) {
	const dir = mkdtempSync(join(tmpdir(), "fetch-ny-oca-test-"));
	try {
		mkdirSync(join(dir, "scrapers"));
		writeFileSync(join(dir, "in.csv"), csvText);
		const res = spawnSync(process.execPath, [SCRIPT, "in.csv", ...args], {
			cwd: dir,
			encoding: "utf8",
			env: { ...process.env, UPLOAD_SECRET: "" },
		});
		const outPath = join(dir, "scrapers", ".tmp-new-york.json");
		const data: CityData | null = existsSync(outPath)
			? JSON.parse(readFileSync(outPath, "utf8"))
			: null;
		return {
			status: res.status,
			stdout: res.stdout,
			stderr: res.stderr,
			data,
		};
	} finally {
		rmSync(dir, { recursive: true, force: true });
	}
}

const names = (data: CityData | null) =>
	(data?.judges ?? []).map((j) => j.name).sort();

test("county_name column: default run keeps only the 12 Kings cases", () => {
	const r = run(csv("county_name"));
	assert.equal(r.status, 0, r.stderr);
	assert.match(r.stdout, /county:\s+county_name/);
	assert.match(r.stdout, /Filtered out 12 non-NYC rows/);
	assert.deepEqual(names(r.data), ["Judge John Kings"]);
	assert.equal(r.data?.total_cases, 12);
});

test("county_name column: --all-counties still keeps all 24 cases", () => {
	const r = run(csv("county_name"), ["--all-counties"]);
	assert.equal(r.status, 0, r.stderr);
	assert.doesNotMatch(r.stdout, /Filtered out/);
	assert.deepEqual(names(r.data), ["Judge Jane Erie", "Judge John Kings"]);
	assert.equal(r.data?.total_cases, 24);
});

test("older county header still filters to NYC", () => {
	const r = run(csv("county"));
	assert.equal(r.status, 0, r.stderr);
	assert.match(r.stdout, /Filtered out 12 non-NYC rows/);
	assert.deepEqual(names(r.data), ["Judge John Kings"]);
	assert.equal(r.data?.total_cases, 12);
});

test("no county column: default run stops with an error and writes nothing", () => {
	const r = run(csv(null));
	assert.notEqual(r.status, 0);
	assert.match(r.stderr, /Could not find a county column/);
	assert.match(r.stderr, /--all-counties/);
	assert.equal(r.data, null);
});

test("no county column: --all-counties keeps all 24 cases", () => {
	const r = run(csv(null), ["--all-counties"]);
	assert.equal(r.status, 0, r.stderr);
	assert.deepEqual(names(r.data), ["Judge Jane Erie", "Judge John Kings"]);
	assert.equal(r.data?.total_cases, 24);
});
