import assert from "node:assert/strict";
import test from "node:test";
import { getSupportedThinkingLevels } from "@earendil-works/pi-ai";
import { parseModelsResponse, toProviderModel } from "../dist/index.js";

// Entries as returned by https://models.mixlayer.ai/v1/models.
const deepseekFlash = {
	id: "deepseek/deepseek-v4.1-flash",
	object: "model",
	created: 1677610602,
	owned_by: "mixlayer",
	context_length: 1048576,
	max_output_tokens: 262144,
	architecture: { input_modalities: ["text", "image"], output_modalities: ["text"] },
	supported_parameters: ["tools", "reasoning", "temperature", "max_tokens", "response_format", "structured_outputs"],
	reasoning: { supported_efforts: ["none", "low", "high", "max"] },
	pricing: { prompt: "0.0000003", completion: "0.0000012", input_cache_read: "0.000000009" },
};

const qwen397b = {
	id: "qwen/qwen3.5-397b-a17b",
	object: "model",
	created: 1677610602,
	owned_by: "mixlayer",
	context_length: 131072,
	max_output_tokens: 262144,
	architecture: { input_modalities: ["text", "image"], output_modalities: ["text"] },
	supported_parameters: ["tools", "reasoning", "temperature", "max_tokens"],
	reasoning: { supported_efforts: ["none", "medium"] },
	pricing: { prompt: "0.0000006", completion: "0.0000036", input_cache_read: "0" },
};

function parseOne(entry) {
	return parseModelsResponse({ object: "list", data: [entry] }).data[0];
}

function toPiModel(entry, transport = "chat-completions") {
	const config = toProviderModel(parseOne(entry), transport);
	return { ...config, provider: "mixlayer", baseUrl: "https://models.mixlayer.ai/v1", api: "openai-completions" };
}

test("maps /v1/models limits, modalities and pricing onto the pi model config", () => {
	const model = toPiModel(deepseekFlash);

	assert.equal(model.id, "deepseek/deepseek-v4.1-flash");
	assert.equal(model.name, "deepseek/deepseek-v4.1-flash");
	assert.equal(model.contextWindow, 1048576);
	assert.equal(model.maxTokens, 262144);
	assert.deepEqual(model.input, ["text", "image"]);
	assert.equal(model.cost.input, 0.3);
	assert.equal(model.cost.output, 1.2);
	assert.equal(model.cost.cacheRead, 0.009);
	assert.equal(model.cost.cacheWrite, 0);
});

test("maps reasoning.supported_efforts onto a pi thinkingLevelMap with none as off", () => {
	const model = toPiModel(deepseekFlash);

	assert.equal(model.reasoning, true);
	assert.deepEqual(model.thinkingLevelMap, {
		off: "none",
		minimal: null,
		low: "low",
		medium: null,
		high: "high",
		xhigh: null,
		max: "max",
	});
	assert.deepEqual(getSupportedThinkingLevels(model), ["off", "low", "high", "max"]);
});

test("exposes only off and medium for a model advertising none and medium", () => {
	assert.deepEqual(getSupportedThinkingLevels(toPiModel(qwen397b)), ["off", "medium"]);
});

test("hides the off level when the model cannot disable reasoning", () => {
	const model = toPiModel({ ...qwen397b, reasoning: { supported_efforts: ["low", "high"] } });

	assert.equal(model.reasoning, true);
	assert.equal(model.thinkingLevelMap.off, null);
	assert.deepEqual(getSupportedThinkingLevels(model), ["low", "high"]);
});

test("treats a model whose only effort is none as non-reasoning", () => {
	const model = toPiModel({ ...qwen397b, reasoning: { supported_efforts: ["none"] } });

	assert.equal(model.reasoning, false);
	assert.equal(model.thinkingLevelMap, undefined);
});

test("falls back to supported_parameters when reasoning efforts are not advertised", () => {
	const { reasoning: _reasoning, ...withoutEfforts } = qwen397b;
	const reasoningModel = toPiModel(withoutEfforts);
	const plainModel = toPiModel({ ...withoutEfforts, supported_parameters: ["tools", "temperature"] });

	assert.equal(reasoningModel.reasoning, true);
	assert.equal(reasoningModel.thinkingLevelMap, undefined);
	assert.equal(plainModel.reasoning, false);
});

test("uses defaults when a model entry carries only an id", () => {
	const model = toPiModel({ id: "qwen/qwen3.6-35b-a3b" });

	assert.equal(model.reasoning, false);
	assert.deepEqual(model.input, ["text"]);
	assert.equal(model.contextWindow, 128000);
	assert.equal(model.maxTokens, 4096);
});

test("keeps the thinkingLevelMap on the Responses transports", () => {
	const config = toProviderModel(parseOne(qwen397b), "responses-websocket-delta");

	assert.equal(config.thinkingLevelMap.off, "none");
	assert.equal(config.thinkingLevelMap.medium, "medium");
	assert.equal(config.compat.sessionAffinityFormat, "openai-nosession");
});
