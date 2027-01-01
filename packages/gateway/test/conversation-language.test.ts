import { expect, test } from "bun:test";
import { conversationLanguageInstruction, routedLanguageInstruction } from "../src/server/conversation-language";
import { LocalizationResolver } from "../src/server/localization";

test("language instructions carry Korean and English conversation language explicitly", () => {
	expect(conversationLanguageInstruction("ko")).toContain("Korean (ko)");
	expect(conversationLanguageInstruction("ko")).toContain("Do not answer in Japanese");
	expect(conversationLanguageInstruction("en")).toContain("English (en)");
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
});

test("quoted-only Korean input resolves Korean", () => {
	const resolver = new LocalizationResolver("en");
	for (const input of ['"안녕하세요. 한국어로 답해 주세요."', "> 한국어로 부탁해요", "「한국어로 부탁해요」"]) {
		expect(resolver.resolveLocale(input)).toBe("ko");
	}
});

test("a Korean request with a long foreign quote still resolves Korean", () => {
	const quote = `"${"This English quotation is deliberately long and describes deployment details. ".repeat(3)}"`;
	const input = `다음 인용문을 한국어로 요약해 주세요.\n\n${quote}`;
	const resolver = new LocalizationResolver("en");
	expect(resolver.resolveLocale(input)).toBe("ko");
});
