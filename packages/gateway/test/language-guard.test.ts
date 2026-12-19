import { expect, test } from "bun:test";
import {
	buildLanguageInstruction,
	checkKanaGuard,
	conversationLanguageInstruction,
	getKanaRatio,
	kanaStats,
	languageRewritePrompt,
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

test("kana guard does not block non-Korean conversations", () => {
	expect(checkKanaGuard("修正内容と判定結果の独立確認も始めました。", "en")).toBeUndefined();
	expect(checkKanaGuard("修正内容と判定結果の独立確認も始めました。", undefined)).toBeUndefined();
});

test("kana guard ignores an isolated kana character but checks the ratio threshold", () => {
	expect(checkKanaGuard("이것은 カ 입니다.", "ko")).toBeUndefined();
	const stats = kanaStats("이것은 カメ 입니다.");
	expect(stats.kanaCount).toBe(2);
	expect(getKanaRatio("이것은 カメ 입니다.")).toBeGreaterThan(0.1);
	expect(checkKanaGuard("이것은 カメ 입니다.", "ko")).toBeDefined();
});

test("language instructions carry Korean and English conversation language explicitly", () => {
	expect(conversationLanguageInstruction("ko")).toContain("Korean (ko)");
	expect(conversationLanguageInstruction("ko")).toContain("Do not answer in Japanese");
	expect(buildLanguageInstruction("en")).toContain("English (en)");
	expect(languageRewritePrompt("ko")).toContain("Rewrite that reply now in Korean only");
});

test("locale resolution ignores code and log blocks so ASCII-heavy Korean stays Korean", () => {
	const code = Array.from({ length: 40 }, (_, index) => `const value${index} = "hello world";`).join("\n");
	const text = ["이 코드를 확인해 주세요.", "```ts", code, "```"].join("\n");
	const resolver = new LocalizationResolver("en");
	expect(resolver.resolveLocale(text)).toBe("ko");
	expect(checkKanaGuard("修正内容と判定結果の独立確認も始めました。", resolver.resolveLocale(text))).toBeDefined();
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
