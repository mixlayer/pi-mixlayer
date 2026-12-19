import assert from "node:assert/strict";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, beforeEach, test } from "node:test";
import mixlayerExtension from "../dist/index.js";

function entry(id, overrides = {}) {
	return {
		id,
		architecture: { input_modalities: ["text"], output_modalities: ["text"] },
		supported_parameters: ["tools", "reasoning"],
		...overrides,
	};
}

const PUBLIC_LIST = [entry("qwen/qwen3.6-35b-a3b")];
const ACCOUNT_LIST = [entry("qwen/qwen3.6-35b-a3b"), entry("qwen/qwen3.5-397b-a17b")];

const originalFetch = globalThis.fetch;
// Restored key by key: replacing process.env with a plain object would stop HOME reaching os.homedir().
const ENV_KEYS = ["HOME", "MIXLAYER_API_KEY", "MIXLAYER_TRANSPORT", "PI_CODING_AGENT_DIR"];
const originalEnv = Object.fromEntries(ENV_KEYS.map((key) => [key, process.env[key]]));
let fetchCalls;

/** Serves ACCOUNT_LIST to authenticated requests and PUBLIC_LIST to anonymous ones, like /v1/models. */
function stubModelsEndpoint(listFor = (auth) => (auth ? ACCOUNT_LIST : PUBLIC_LIST)) {
	globalThis.fetch = async (_url, init) => {
		const auth = init?.headers?.Authorization;
		fetchCalls.push(auth);
		return Response.json({ object: "list", data: listFor(auth) });
	};
}

async function loadProvider() {
	let provider;
	await mixlayerExtension({
		registerProvider: (_id, config) => {
			provider = config;
		},
		on() {},
		registerCommand() {},
		setModel() {},
	});
	return provider;
}

function refreshContext(key, allowNetwork = true) {
	return {
		credential: key ? { type: "api_key", key } : undefined,
		allowNetwork,
		signal: new AbortController().signal,
		publish: async () => true,
	};
}

const ids = (models) => models.map((model) => model.id);

beforeEach(async () => {
	process.env.HOME = await mkdtemp(join(tmpdir(), "pi-mixlayer-test-"));
	delete process.env.MIXLAYER_API_KEY;
	delete process.env.MIXLAYER_TRANSPORT;
	delete process.env.PI_CODING_AGENT_DIR;
	fetchCalls = [];
	stubModelsEndpoint();
});

afterEach(() => {
	globalThis.fetch = originalFetch;
	for (const [key, value] of Object.entries(originalEnv)) {
		if (value === undefined) {
			delete process.env[key];
		} else {
			process.env[key] = value;
		}
	}
});

test("registers the public model list before login without sending an Authorization header", async () => {
	const provider = await loadProvider();

	assert.deepEqual(fetchCalls, [undefined]);
	assert.deepEqual(ids(provider.models), ["qwen/qwen3.6-35b-a3b"]);
});

test("refreshes to the account's model list with the key pi passes after /login", async () => {
	const provider = await loadProvider();
	const refreshed = await provider.refreshModels(refreshContext("key-b"));

	assert.equal(fetchCalls.at(-1), "Bearer key-b");
	assert.deepEqual(ids(refreshed), ["qwen/qwen3.6-35b-a3b", "qwen/qwen3.5-397b-a17b"]);
});

test("keeps the refreshed account list when pi restores catalogs without network", async () => {
	const provider = await loadProvider();
	await provider.refreshModels(refreshContext("key-b"));
	const callsBefore = fetchCalls.length;

	const restored = await provider.refreshModels(refreshContext("key-b", false));

	assert.equal(fetchCalls.length, callsBefore);
	assert.deepEqual(ids(restored), ["qwen/qwen3.6-35b-a3b", "qwen/qwen3.5-397b-a17b"]);
});

test("reuses a fresh cached list for the same account without refetching", async () => {
	process.env.MIXLAYER_API_KEY = "key-a";
	await loadProvider();
	const provider = await loadProvider();

	assert.deepEqual(fetchCalls, ["Bearer key-a"]);
	assert.deepEqual(ids(provider.models), ["qwen/qwen3.6-35b-a3b", "qwen/qwen3.5-397b-a17b"]);
});

test("refetches instead of serving one account's cached list to another account", async () => {
	stubModelsEndpoint((auth) => (auth === "Bearer key-a" ? ACCOUNT_LIST : PUBLIC_LIST));
	process.env.MIXLAYER_API_KEY = "key-a";
	await loadProvider();

	process.env.MIXLAYER_API_KEY = "key-b";
	const provider = await loadProvider();

	assert.deepEqual(fetchCalls, ["Bearer key-a", "Bearer key-b"]);
	assert.deepEqual(ids(provider.models), ["qwen/qwen3.6-35b-a3b"]);
});

async function readCacheFile() {
	return readFile(join(process.env.HOME, ".pi", "agent", "mixlayer-models-cache.json"), "utf8");
}

test("scopes the cache to the Mixlayer key id, so a rotated secret reuses it", async () => {
	process.env.MIXLAYER_API_KEY = "sk_mxl_Ab12Cd34_firstsecret";
	await loadProvider();
	process.env.MIXLAYER_API_KEY = "sk_mxl_Ab12Cd34_rotatedsecret";
	await loadProvider();

	assert.deepEqual(fetchCalls, ["Bearer sk_mxl_Ab12Cd34_firstsecret"]);
	const cache = await readCacheFile();
	assert.equal(JSON.parse(cache).account, "Ab12Cd34");
	assert.ok(!cache.includes("firstsecret"));
});

test("scopes the cache to a truncated hash for keys not in the sk_mxl_ format", async () => {
	process.env.MIXLAYER_API_KEY = "legacy-format-key";
	await loadProvider();

	const cache = await readCacheFile();
	assert.match(JSON.parse(cache).account, /^[0-9a-f]{16}$/);
	assert.ok(!cache.includes("legacy-format-key"));
});

test("skips models that cannot return text or call tools", async () => {
	stubModelsEndpoint(() => [
		entry("qwen/qwen3.6-35b-a3b"),
		entry("acme/embedder", { architecture: { input_modalities: ["text"], output_modalities: ["embeddings"] } }),
		entry("acme/no-tools", { supported_parameters: ["temperature"] }),
		{ id: "acme/no-metadata" },
	]);

	const provider = await loadProvider();

	assert.deepEqual(ids(provider.models), ["qwen/qwen3.6-35b-a3b", "acme/no-metadata"]);
});

test("falls back to the default model ids when offline before login", async () => {
	globalThis.fetch = async () => {
		throw new TypeError("fetch failed");
	};

	const provider = await loadProvider();

	assert.deepEqual(ids(provider.models), ["qwen/qwen3.5-397b-a17b", "qwen/qwen3.6-35b-a3b"]);
});
