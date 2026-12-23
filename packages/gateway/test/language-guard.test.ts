import { expect, test } from "bun:test";
import {
	buildLanguageInstruction,
	checkKanaGuard,
	conversationLanguageInstruction,
	getKanaRatio,
	kanaStats,
	languageRewritePrompt,
	routedLanguageInstruction,
} from "../src/server/language-guard";
import { LocalizationResolver } from "../src/server/localization";

test("kana guard blocks a Japanese reply in a Korean conversation", () => {
	const violation = checkKanaGuard("修正内容と判定結果の独立確認も始めました。目安は5〜10分です。", "ko");
	expect(violation).toBeDefined();
	expect(violation?.blocked).toBe(true);
	expect(violation?.kanaCount).toBeGreaterThan(5);
	expect(violation?.kanaRatio).toBeGreaterThan(0.1);
});

test("kana guard allows a Korean reply and Korean with Hanja", () => {
	expect(checkKanaGuard("수정 내용과 판정 결과를 확인했습니다. 5~10분 정도 걸립니다.", "ko")).toBeUndefined();
	expect(checkKanaGuard("韓國의 歷史와 文化를 정리했습니다.", "ko")).toBeUndefined();
});

test("kana guard ignores Japanese inside quotes", () => {
	expect(checkKanaGuard('고객이 "こんにちは、ありがとうございます" 라고 말했습니다.', "ko")).toBeUndefined();
	expect(checkKanaGuard("안내 문구는 「修正内容と判定結果の独立確認」였습니다.", "ko")).toBeUndefined();
	expect(checkKanaGuard("그 문장은 ‘おはようございます’ 였습니다.", "ko")).toBeUndefined();
	expect(checkKanaGuard("“ありがとうございます”라고 답했습니다.", "ko")).toBeUndefined();
});

test("kana guard ignores Japanese inside code blocks, inline code, and block quotes", () => {
	const text = [
		"예시 코드입니다:",
		"```ts",
		'const greeting = "こんにちは、世界";',
		"```",
		"인라인 예시는 `おはようございます` 입니다.",
		"> 引用: ありがとうございます",
	].join("\n");
	expect(checkKanaGuard(text, "ko")).toBeUndefined();
});

test("kana guard still blocks Japanese prose around quoted Japanese", () => {
	const text = '그는 "ありがとう"라고 했지만, 修正内容と判定結果の独立確認も始めました。';
	expect(checkKanaGuard(text, "ko")).toBeDefined();
});

test("kana guard validates both supported destinations and ignores unknown locales", () => {
	expect(checkKanaGuard("The deploy is blocked on release r-1.", "en")).toBeUndefined();
	expect(checkKanaGuard("요약을 한국어로 전달했습니다.", "en")).toBeDefined();
	expect(checkKanaGuard("修正内容と判定結果の独立確認も始めました。", "en")).toBeDefined();
	expect(checkKanaGuard("修正内容と判定結果の独立確認も始めました。", undefined)).toBeUndefined();
});

test("kana guard ignores an isolated kana character but checks the ratio threshold", () => {
	expect(checkKanaGuard("이것은 カ 입니다.", "ko")).toBeUndefined();
	const stats = kanaStats("이것은 カメ 입니다.");
	expect(stats.kanaCount).toBe(2);
	expect(getKanaRatio("이것은 カメ 입니다.")).toBeGreaterThan(0.1);
	expect(checkKanaGuard("이것은 カメ 입니다.", "ko")).toBeDefined();
});

test("kana guard rejects a standalone one-kana utterance but allows isolated kana in Korean prose", () => {
	expect(checkKanaGuard("あ", "ko")).toBeDefined();
	expect(checkKanaGuard("ア", "ko")).toBeDefined();
	expect(checkKanaGuard("あ。", "ko")).toBeDefined();
	expect(checkKanaGuard("「あ」", "ko")).toBeDefined();
	expect(checkKanaGuard("이것은 カ 입니다.", "ko")).toBeUndefined();
});

test("language instructions carry Korean and English conversation language explicitly", () => {
	expect(conversationLanguageInstruction("ko")).toContain("Korean (ko)");
	expect(conversationLanguageInstruction("ko")).toContain("Do not answer in Japanese");
	expect(buildLanguageInstruction("en")).toContain("English (en)");
	expect(languageRewritePrompt("ko")).toContain("Rewrite that reply now in Korean only");
});

test("routed language guidance names destination languages for cross-room posts and handoffs", () => {
	const instruction = routedLanguageInstruction([
		{ label: "ops / discord/channel/ko-room", locale: "ko" },
		{ label: "discord/channel/en-room", locale: "en" },
	]);
	expect(instruction).toContain("[POST:] and [HANDOFF:]");
	expect(instruction).toContain("not this conversation's language");
	expect(instruction).toContain("ops / discord/channel/ko-room -> Korean (ko)");
	expect(instruction).toContain("discord/channel/en-room -> English (en)");
});

test("locale resolution ignores code and log blocks so ASCII-heavy Korean stays Korean", () => {
	const code = Array.from({ length: 40 }, (_, index) => `const value${index} = "hello world";`).join("\n");
	const text = ["이 코드를 확인해 주세요.", "```ts", code, "```"].join("\n");
	const resolver = new LocalizationResolver("en");
	expect(resolver.resolveLocale(text)).toBe("ko");
	expect(checkKanaGuard("修正内容と判定結果の独立確認も始めました。", resolver.resolveLocale(text))).toBeDefined();
});

test("quoted-only Korean input resolves Korean and activates the kana guard", () => {
	const resolver = new LocalizationResolver("en");
	for (const input of ['"안녕하세요. 한국어로 답해 주세요."', "> 한국어로 부탁해요", "「한국어로 부탁해요」"]) {
		expect(resolver.resolveLocale(input)).toBe("ko");
		expect(checkKanaGuard("修正内容と判定結果の独立確認も始めました。", resolver.resolveLocale(input))).toBeDefined();
	}
});

test("a Korean request with a long foreign quote still resolves Korean and guards the reply", () => {
	const quote = `"${"This English quotation is deliberately long and describes deployment details. ".repeat(3)}"`;
	const input = `다음 인용문을 한국어로 요약해 주세요.\n\n${quote}`;
	const resolver = new LocalizationResolver("en");
	expect(resolver.resolveLocale(input)).toBe("ko");
	expect(checkKanaGuard("Here is the deployment summary.", resolver.resolveLocale(input))).toBeDefined();
});

test("kana guard ignores Discord multiline quotes through the end of the message", () => {
	const text = ["한국어로 정리했습니다.", ">>> 修正内容と判定結果の独立確認も始めました。", "目安は5〜10分です。"].join(
		"\n",
	);
	expect(checkKanaGuard(text, "ko")).toBeUndefined();
});

test("kana guard does not count katakana middle-dot punctuation as kana", () => {
	expect(kanaStats("네・네・네").kanaCount).toBe(0);
	expect(checkKanaGuard("네・네・네", "ko")).toBeUndefined();
});

// Quote/code/blockquote exemptions apply to spans inside a prose reply. A reply
// whose entire content is exempt is evaluated as its underlying text so a
// fully quoted or fenced reply cannot bypass the language guard.
test("language guard rejects quote-only and fence-only replies", () => {
	expect(checkKanaGuard("「修正内容と判定結果の独立確認も始めました。」", "ko")).toBeDefined();
	expect(checkKanaGuard('"修正内容と判定結果の独立確認も始めました。"', "ko")).toBeDefined();
	expect(checkKanaGuard("```\n修正内容と判定結果の独立確認も始めました。\n```", "ko")).toBeDefined();
	expect(checkKanaGuard("> 修正内容と判定結果の独立確認も始めました。", "ko")).toBeDefined();
	expect(checkKanaGuard('"This is an entirely quoted English answer."', "ko")).toBeDefined();
	expect(checkKanaGuard("「한국어로 정리했습니다.」", "ko")).toBeUndefined();
});

test("language guard blocks English and Chinese prose in a Korean conversation", () => {
	const english = checkKanaGuard("Here is the summary of the deployment result.", "ko");
	expect(english?.blocked).toBe(true);
	expect(english?.code).toBe("non_korean_in_korean_conversation");
	const chinese = checkKanaGuard("这是部署结果的总结。", "ko");
	expect(chinese?.blocked).toBe(true);
	expect(chinese?.code).toBe("non_korean_in_korean_conversation");
});

test("language guard keeps quotes and code exempt with English prose", () => {
	const text = [
		'The summary says "한국어 요약입니다." in a quoted example.',
		"Use the identifier `값` in this code snippet.",
		"```ts",
		'const message = "한국어 문장";',
		"```",
	].join("\n");
	expect(checkKanaGuard(text, "en")).toBeUndefined();
	expect(checkKanaGuard('```ts\nconst value = "한국어";\n```', "en")).toBeUndefined();
});

test("language guard keeps quotes, quotes of translations and code exempt with Korean prose", () => {
	const text = [
		'수정 내용을 정리했습니다. 원문은 "This is quoted English." 입니다.',
		"번역하면 다음 문장입니다: 「修正内容と判定結果の独立確認」",
		"```ts",
		'const message = "こんにちは世界";',
		"```",
	].join("\n");
	expect(checkKanaGuard(text, "ko")).toBeUndefined();
	expect(checkKanaGuard("```ts\nconst value = 1;\n```", "ko")).toBeUndefined();
	expect(checkKanaGuard("`const value = 1;`", "ko")).toBeUndefined();
});

test("language guard falls back to English in fenced code when no Korean prose surrounds it", () => {
	expect(checkKanaGuard("```\nThis is an entirely fenced English answer.\n```", "ko")).toBeDefined();
});

test("language guard checks prose wrapped in code markers even with punctuation", () => {
	for (const text of [
		"`This is an English answer (see notes).`",
		"```\nThis is an English answer (see notes).\n```",
		"```text\nThis is an English answer (see notes); read [notes].\n```",
		"```This is an English answer (see notes).```",
	]) {
		const violation = checkKanaGuard(text, "ko");
		expect(violation?.blocked).toBe(true);
		expect(violation?.code).toBe("non_korean_in_korean_conversation");
	}
});

test("language guard allows Korean prose with redaction placeholders and technical tokens", () => {
	expect(
		checkKanaGuard(
			"형님 요청하신 키입니다: [REDACTED:known_secret] / base64 [REDACTED:known_secret]AbC123 / [REDACTED:anthropic_key]",
			"ko",
		),
	).toBeUndefined();
	expect(checkKanaGuard("설정 값은 SOME_ENV_VAR 와 v2 입니다.", "ko")).toBeUndefined();
});

test("language guard allows Korean prose with a MEDIA file-path line", () => {
	expect(checkKanaGuard("여기요\nMEDIA:/tmp/gajaeway/workspace/report.csv", "ko")).toBeUndefined();
	expect(checkKanaGuard("MEDIA:/tmp/gajaeway/workspace/report.csv", "ko")).toBeUndefined();
	expect(checkKanaGuard("파일은 /tmp/gajaeway/workspace/report.csv 입니다.", "ko")).toBeUndefined();
});

test("language guard admits syntax-only code with kana identifiers but rejects prose-like fences", () => {
	const fencedCode = ["```ts", "function あいさつ() {", "  return 1;", "}", "```"].join("\n");
	expect(checkKanaGuard(fencedCode, "ko")).toBeUndefined();
	expect(checkKanaGuard("`function あいさつ() {}`", "ko")).toBeUndefined();
	const proseFence = ["```", "修正内容と判定結果の独立確認も始めました。", "```"].join("\n");
	expect(checkKanaGuard(proseFence, "ko")).toBeDefined();
});

test("language guard still blocks English prose alongside placeholders and paths", () => {
	const withPlaceholder = checkKanaGuard("Here is the requested key: [REDACTED:known_secret] and more details.", "ko");
	expect(withPlaceholder?.blocked).toBe(true);
	expect(withPlaceholder?.code).toBe("non_korean_in_korean_conversation");
	const withMedia = checkKanaGuard("Here is the deployment summary.\nMEDIA:/tmp/gajaeway/workspace/report.csv", "ko");
	expect(withMedia?.blocked).toBe(true);
	expect(withMedia?.code).toBe("non_korean_in_korean_conversation");
	const withPath = checkKanaGuard("See /tmp/gajaeway/workspace/report.csv for the full English details.", "ko");
	expect(withPath?.blocked).toBe(true);
});
