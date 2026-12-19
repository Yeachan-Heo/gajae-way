import type { SupportedLocale } from "./localization";

/** Kana (hiragana/katakana) beyond this share of prose letters in a Korean reply is a language violation. */
export const KANA_RATIO_THRESHOLD = 0.1;
/** A couple of stray kana characters are quoted/annotated prose, not an answer language switch. */
export const MIN_KANA_COUNT = 2;
/** One in-turn rewrite request before withholding the violating reply with a visible notice. */
export const MAX_LANGUAGE_REWRITE_ATTEMPTS = 1;

export interface KanaGuardViolation {
	readonly blocked: true;
	readonly code: "kana_in_korean_conversation";
	readonly reason: string;
	readonly kanaCount: number;
	readonly letterCount: number;
	readonly kanaRatio: number;
}

function isKana(codePoint: number): boolean {
	return (
		(codePoint >= 0x3040 && codePoint <= 0x30ff) ||
		(codePoint >= 0x31f0 && codePoint <= 0x31ff) ||
		(codePoint >= 0xff66 && codePoint <= 0xff9f)
	);
}

/**
 * Removes code and quoted spans so quoted Japanese, Hanja names, or code samples
 * do not count as the reply's own language. Hanja are CJK ideographs, not kana,
 * and remain prose (they affect the denominator without raising the kana count).
 */
export function stripNonProse(text: string): string {
	return text
		.replace(/```[\s\S]*?```/g, " ")
		.replace(/~~~[\s\S]*?~~~/g, " ")
		.replace(/`[^`\n]*`/g, " ")
		.replace(/^[ \t]*>>>[\s\S]*$/m, " ")
		.replace(/^[ \t]*>.*$/gm, " ")
		.replace(/"[^"\n]*"/g, " ")
		.replace(/“[^”\n]*”/g, " ")
		.replace(/‘[^’\n]*’/g, " ")
		.replace(/「[^」\n]*」/g, " ")
		.replace(/『[^』\n]*』/g, " ")
		.replace(/«[^»\n]*»/g, " ")
		.replace(/„[^“\n]*“/g, " ")
		.replace(/(^|[^\p{L}\p{N}])'[^'\n]*'(?=$|[^\p{L}\p{N}])/gu, "$1 ");
}

/** Kana share among prose letters; code blocks, block quotes and quoted spans are excluded. */
export function kanaStats(text: string): {
	readonly kanaCount: number;
	readonly letterCount: number;
	readonly kanaRatio: number;
} {
	const prose = stripNonProse(text);
	let kanaCount = 0;
	let letterCount = 0;
	for (const char of prose) {
		const codePoint = char.codePointAt(0);
		if (codePoint === undefined) continue;
		if (!/\p{L}/u.test(char)) continue;
		letterCount++;
		if (isKana(codePoint)) kanaCount++;
	}
	return { kanaCount, letterCount, kanaRatio: letterCount > 0 ? kanaCount / letterCount : 0 };
}

/** Kana ratio over prose letters (0 when there are no prose letters). */
export function getKanaRatio(text: string): number {
	return kanaStats(text).kanaRatio;
}

/** Returns the violation when a Korean conversation reply contains too much Japanese kana. */
export function checkKanaGuard(
	text: string,
	conversationLanguage: SupportedLocale | undefined,
): KanaGuardViolation | undefined {
	if (conversationLanguage !== "ko") return undefined;
	const stats = kanaStats(text);
	if (stats.kanaCount < MIN_KANA_COUNT || stats.kanaRatio <= KANA_RATIO_THRESHOLD) return undefined;
	return {
		blocked: true,
		code: "kana_in_korean_conversation",
		reason: `reply contains Japanese kana (${stats.kanaCount}/${stats.letterCount} letters, ${(stats.kanaRatio * 100).toFixed(1)}%) in a Korean conversation`,
		...stats,
	};
}

/** Explicit conversation-language directive for internal, lane-report and monitor prompts. */
export function conversationLanguageInstruction(locale: SupportedLocale): string {
	if (locale === "ko") {
		return "Conversation language: Korean (ko). Write every reply to this conversation in Korean, including replies to internal reports and monitor results. Do not answer in Japanese or any other language.";
	}
	return "Conversation language: English (en). Write every reply to this conversation in English, including replies to internal reports and monitor results.";
}

export const buildLanguageInstruction = conversationLanguageInstruction;

/** Prompt directive for the single in-turn rewrite after the pre-send guard holds a reply. */
export function languageRewritePrompt(locale: SupportedLocale): string {
	if (locale === "ko") {
		return "Language guard: Your previous reply was withheld because this conversation is Korean and the reply contained Japanese kana. Rewrite that reply now in Korean only. Do not redo completed work, do not repeat tool calls, and return only the corrected reply text.";
	}
	return "Language guard: Your previous reply was withheld because it did not match the conversation language. Rewrite that reply now in English only. Do not redo completed work, do not repeat tool calls, and return only the corrected reply text.";
}

export function languageGuardRetryMetaKey(originKey: string, triggerMessageId: string): string {
	return `language-guard:retry:${originKey}:${triggerMessageId}`;
}

export function languageRewriteDirectiveMetaKey(originKey: string, triggerMessageId: string): string {
	return `language-guard:rewrite:${originKey}:${triggerMessageId}`;
}
