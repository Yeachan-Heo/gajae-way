import { test } from "bun:test";
import { strict as assert } from "node:assert";
import {
	renderHandoffFailure,
	renderHandoffPointer,
	renderWakeFailure,
	renderWatchFailure,
	renderWatchRegistered,
} from "../src/server/handoff";
import {
	detectLanguage,
	EN_CATALOG,
	isLegacyTerminalFallbackNotice,
	KO_CATALOG,
	LocalizationResolver,
} from "../src/server/localization";

test("detectLanguage detects Korean with Hangul characters", () => {
	// Korean text with significant Hangul ratio
	const koreanText = "안녕하세요. 이것은 한국어입니다.";
	assert.equal(detectLanguage(koreanText), "ko");
});

test("detectLanguage detects English with ASCII characters", () => {
	const englishText = "Hello, this is English text.";
	assert.equal(detectLanguage(englishText), "en");
});

test("detectLanguage returns undefined for text with low Hangul and low Latin ratio", () => {
	// Numbers, symbols, and spaces with minimal recognizable language markers
	const mixedText = "123 한 456 789 ... !!! ???";
	const result = detectLanguage(mixedText);
	// Should return undefined when neither language ratio is high enough
	assert.equal(result, undefined, "Should not detect language in symbol/number-heavy text");
});

test("detectLanguage handles empty string", () => {
	assert.equal(detectLanguage(""), undefined);
	assert.equal(detectLanguage("   "), undefined);
});

test("detectLanguage keeps quoted-only Korean human input", () => {
	assert.equal(detectLanguage('"안녕하세요. 한국어로 답해 주세요."'), "ko");
	assert.equal(detectLanguage("> 한국어로 부탁해요"), "ko");
	assert.equal(detectLanguage("「한국어로 부탁해요」"), "ko");
	assert.equal(detectLanguage("“한국어로 부탁해요”"), "ko");
});

test("LocalizationResolver does not fall back to English for quoted-only Korean", () => {
	const resolver = new LocalizationResolver("en");
	const quoted = '"안녕하세요. 한국어로 답해 주세요."';
	assert.equal(resolver.resolveLocale(quoted), "ko");
	assert(resolver.render("reply.withheld.language", undefined, quoted).includes("한국어"));
});

test("English withholding notices do not hardcode Korean as the expected language", () => {
	const resolver = new LocalizationResolver("en");
	const reply = resolver.renderForLocale("reply.withheld.language", "en");
	const post = resolver.renderForLocale("post.withheld.language", "en");
	assert(reply.includes("conversation language"));
	assert(post.includes("destination conversation's language"));
	assert(!reply.includes("Korean"));
	assert(!post.includes("Korean"));
});

test("detectLanguage prefers unquoted human prose over foreign quoted text", () => {
	const longEnglishQuote = `"${"This is a deliberately long English quotation about release notes and deployment status. ".repeat(3)}"`;
	assert.equal(detectLanguage(`다음 인용문을 한국어로 요약해 주세요.\n\n${longEnglishQuote}`), "ko");
	assert.equal(detectLanguage('Please summarize this.\n\n"한국어로 부탁해요."'), "en");
	assert.equal(detectLanguage('"Hello, this is quoted English text."'), "en");
});

test("LocalizationResolver renders English by default", () => {
	const resolver = new LocalizationResolver("en");
	const message = resolver.render("turn.held.unresolved");
	assert(message.includes("[turn held]"));
	assert(message.includes("I could not confirm"));
});

test("LocalizationResolver renders Korean when specified", () => {
	const resolver = new LocalizationResolver("ko");
	const message = resolver.render("turn.held.unresolved");
	assert(message.includes("[턴 보류됨]"));
	assert(message.includes("완료되었는지 확인할 수 없어"));
});

test("LocalizationResolver detects Korean from last human message", () => {
	const resolver = new LocalizationResolver("en");
	const koreanMessage = "안녕하세요, 이건 한국어입니다.";
	const rendered = resolver.render("turn.held.capacity", { live: "5", max: "10" }, koreanMessage);
	assert(rendered.includes("[턴 보류됨]"));
});

test("LocalizationResolver respects English detection for English messages", () => {
	const resolver = new LocalizationResolver("ko");
	// Even with ko default, English message should be detected and rendered in English
	const englishMessage = "Hello, this is English text.";
	const rendered = resolver.render("turn.held.capacity", { live: "5", max: "10" }, englishMessage);
	assert(rendered.includes("[turn held]"), "Should render English message in English even with ko default");
});

test("LocalizationResolver substitutes variables correctly", () => {
	const resolver = new LocalizationResolver("en");
	const rendered = resolver.render("turn.held.capacity", { live: "7", max: "10" });
	assert(rendered.includes("7"));
	assert(rendered.includes("10"));
});

test("LocalizationResolver preserves dollar replacement patterns literally", () => {
	const resolver = new LocalizationResolver("en");
	const target = "$$ $& $` $' $1 $<target>";
	assert.equal(
		resolver.render("watch.failure", { target, reason: "unavailable" }),
		`Watch for ${target} failed: unavailable. No watch was registered.`,
	);
});

test("LocalizationResolver does not substitute placeholders inside variable values", () => {
	const resolver = new LocalizationResolver("en");
	assert.equal(
		resolver.render("watch.failure", { target: "{reason}", reason: "unavailable" }),
		"Watch for {reason} failed: unavailable. No watch was registered.",
	);
});

test("LocalizationResolver preserves unresolved placeholders and accepts empty values", () => {
	const resolver = new LocalizationResolver("en");
	assert.equal(
		resolver.render("watch.failure", { target: "" }),
		"Watch for  failed: {reason}. No watch was registered.",
	);
});

test("LocalizationResolver handles missing message ID with English fallback", () => {
	const resolver = new LocalizationResolver("en");
	const rendered = resolver.render("nonexistent.message.id");
	// Should return the messageId itself as fallback
	assert(rendered.includes("nonexistent"));
});

test("EN_CATALOG has all expected message IDs", () => {
	const expectedIds = [
		"turn.held.unresolved",
		"turn.held.capacity",
		"turn.held.broker_wedged",
		"turn.held.broker_discovery_absent",
		"turn.held.sdk_unavailable",
		"turn.completed.text_unrecoverable",
		"notice.agent_run",
		"watch.registered",
		"watch.failure",
		"wake.failure",
		"handoff.pointer",
		"handoff.failure",
		"post.withheld.language",
	];
	for (const id of expectedIds) {
		assert(EN_CATALOG[id], `EN_CATALOG missing ${id}`);
		assert.equal(typeof EN_CATALOG[id], "string");
	}
});

test("KO_CATALOG has all expected message IDs", () => {
	const expectedIds = [
		"turn.held.unresolved",
		"turn.held.capacity",
		"turn.held.broker_wedged",
		"turn.held.broker_discovery_absent",
		"turn.held.sdk_unavailable",
		"turn.completed.text_unrecoverable",
		"notice.agent_run",
		"watch.registered",
		"watch.failure",
		"wake.failure",
		"handoff.pointer",
		"handoff.failure",
		"post.withheld.language",
	];
	for (const id of expectedIds) {
		assert(KO_CATALOG[id], `KO_CATALOG missing ${id}`);
		assert.equal(typeof KO_CATALOG[id], "string");
	}
});

test("Korean messages are different from English", () => {
	const enResolver = new LocalizationResolver("en");
	const koResolver = new LocalizationResolver("ko");

	const enMsg = enResolver.render("turn.held.unresolved");
	const koMsg = koResolver.render("turn.held.unresolved");

	assert.notEqual(enMsg, koMsg, "English and Korean messages should be different");
	assert(enMsg.includes("[turn held]"));
	assert(koMsg.includes("[턴 보류됨]"));
});

test("LocalizationResolver with high Hangul ratio detects Korean", () => {
	const resolver = new LocalizationResolver("en");
	// Text with over 10% Hangul characters
	const koreanDominant = "한국어입니다. 이것은 테스트입니다.";
	const rendered = resolver.render("turn.held.capacity", { live: "1", max: "2" }, koreanDominant);
	// Should be rendered in Korean
	assert(rendered.includes("[턴 보류됨]"));
});

test("detectLanguage detects Korean even with English words", () => {
	// Korean-dominant text with some English words
	const koreanWithEnglish = "Hello 안녕하세요. 한국어 테스트입니다. World";
	const result = detectLanguage(koreanWithEnglish);
	assert.equal(result, "ko", "Should detect Korean as dominant language");
});

test("LocalizationResolver.setDefaultLocale updates the default", () => {
	const resolver = new LocalizationResolver("en");
	let rendered = resolver.render("turn.held.unresolved");
	assert(rendered.includes("[turn held]"), "Should start with English");

	// Update to Korean
	resolver.setDefaultLocale("ko");
	rendered = resolver.render("turn.held.unresolved");
	assert(rendered.includes("[턴 보류됨]"), "Should now render in Korean");

	// Update back to English
	resolver.setDefaultLocale("en");
	rendered = resolver.render("turn.held.unresolved");
	assert(rendered.includes("[turn held]"), "Should render in English again");
});

test("terminal pending and lost notices localize through the resolver", () => {
	const resolver = new LocalizationResolver("en");
	const koreanText = "한국어 질문입니다";
	const pending = resolver.render("turn.completed.text_pending", undefined, koreanText);
	const lost = resolver.render("turn.completed.text_lost", undefined, koreanText);
	assert(pending.includes("[턴 완료됨]"), "pending notice should render in Korean");
	assert(lost.includes("[턴 완료됨]"), "lost notice should render in Korean");
	assert(resolver.render("turn.completed.text_pending").includes("[turn completed]"), "default should be English");
});

test("legacy terminal fallback notices are recognized across locales and internal notices", () => {
	for (const text of [
		EN_CATALOG["turn.completed.text_unrecoverable"],
		EN_CATALOG["turn.completed.internal_text_unrecoverable"],
		KO_CATALOG["turn.completed.text_unrecoverable"],
		KO_CATALOG["turn.completed.internal_text_unrecoverable"],
	])
		assert(isLegacyTerminalFallbackNotice(text), "catalog fallback notice should be recognized");
	assert(!isLegacyTerminalFallbackNotice("ordinary answer"), "ordinary text must not be treated as a fallback notice");
});

test("renderWatchRegistered with localization resolver renders Korean for Korean text", () => {
	const resolver = new LocalizationResolver("en");
	const koreanText = "한국어 테스트입니다";
	const rendered = renderWatchRegistered("target", "2026-12-18T12:00:00Z", resolver, koreanText);
	assert(rendered.includes("모니터링하고"), "Should render in Korean when Korean text is detected");
});

test("renderWatchRegistered without localization resolver returns English", () => {
	const rendered = renderWatchRegistered("target", "2026-12-18T12:00:00Z");
	assert(rendered.includes("Watching"), "Should render in English without localization resolver");
});

test("renderWatchFailure with localization resolver renders Korean for Korean text", () => {
	const resolver = new LocalizationResolver("en");
	const koreanText = "한국어 테스트입니다";
	const rendered = renderWatchFailure("target", "some reason", resolver, koreanText);
	assert(rendered.includes("감시 실패"), "Should render in Korean when Korean text is detected");
});

test("renderWakeFailure with localization resolver renders Korean for Korean text", () => {
	const resolver = new LocalizationResolver("en");
	const koreanText = "한국어 테스트입니다";
	const rendered = renderWakeFailure("target", "some reason", resolver, koreanText);
	assert(rendered.includes("웨이크 실패"), "Should render in Korean when Korean text is detected");
});

test("renderHandoffPointer with localization resolver renders Korean for Korean text", () => {
	const resolver = new LocalizationResolver("en");
	const koreanText = "한국어 테스트입니다";
	const rendered = renderHandoffPointer("targetLabel", resolver, koreanText);
	assert(rendered.includes("이동됨"), "Should render in Korean when Korean text is detected");
});

test("renderHandoffFailure with localization resolver renders Korean for Korean text", () => {
	const resolver = new LocalizationResolver("en");
	const koreanText = "한국어 테스트입니다";
	const rendered = renderHandoffFailure("target", "some reason", resolver, koreanText);
	assert(rendered.includes("핸드오프 실패"), "Should render in Korean when Korean text is detected");
});
