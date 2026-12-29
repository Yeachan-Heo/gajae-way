import type { SupportedLocale } from "./localization";

/** Removes code, URLs, mentions and technical tokens so they do not count as the speaker's language. */
function stripCodeAndTechnical(text: string): string {
	return stripTechnicalTokens(text)
		.replace(/```[\s\S]*?```/g, " ")
		.replace(/~~~[\s\S]*?~~~/g, " ")
		.replace(/`[^`\n]*`/g, " ")
		.replace(/https?:\/\/\S+/gi, " ")
		.replace(/<[#@!&][^>\n]+>/g, " ");
}

export function stripNonProse(text: string): string {
	return stripCodeAndTechnical(text)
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

/**
 * Text inspected for an incoming human message's language. Code and technical
 * tokens are stripped, but quoted text is kept because a message
 * that is only a quote still carries the speaker's language.
 */
export function stripNonProseForLocale(text: string): string {
	return stripCodeAndTechnical(text).replace(/^[ \t]*>{1,3}[ \t]?/gm, " ");
}

function stripProtocolTokens(text: string): string {
	return text.replace(/\[(?:SILENT|SHUTUP|BREAK|REACT:[^\]\n]+|REPLY:[^\]\s]+)\]/g, " ");
}

/**
 * Technical tokens are not prose letters: redaction placeholders, MEDIA file
 * lines, paths and identifier-like tokens must not outweigh the speaker's own words.
 */
function stripTechnicalTokens(text: string): string {
	return stripProtocolTokens(text)
		.replace(/\[REDACTED:[^\]\n]+\]/g, " ")
		.replace(/^[ \t]*MEDIA:[^\n]*$/gm, " ")
		.replace(/(^|[\s([{"'])(?:~\/|[A-Za-z]:\\|\/)[A-Za-z0-9._~@%+=/\\:-]*/g, "$1 ")
		.replace(/(^|[\s([{"'])(?:[A-Za-z0-9._~@%+-]+\/){2,}[A-Za-z0-9._~@%+-]+/g, "$1 ")
		.replace(/(^|[\s([{"'])[A-Za-z0-9._~@%+-]+\/[A-Za-z0-9._~@%+-]+\.[A-Za-z0-9]{1,8}/g, "$1 ")
		.replace(/\b[A-Za-z][A-Za-z0-9]*(?:_[A-Za-z0-9]+)+\b/g, " ")
		.replace(/\b(?=[A-Za-z_]*\d)[A-Za-z_][A-Za-z0-9_]*\b/g, " ");
}

/** Explicit conversation-language directive for internal, lane-report and monitor prompts. */
export function conversationLanguageInstruction(locale: SupportedLocale): string {
	if (locale === "ko") {
		return "Conversation language: Korean (ko). Write every reply to this conversation in Korean, including replies to internal reports and monitor results. Do not answer in Japanese, Chinese, English, or any other language.";
	}
	return "Conversation language: English (en). Write every reply to this conversation in English, including replies to internal reports and monitor results.";
}

/** One configured destination whose language differs from the authoring conversation. */
export interface RoutedLanguageDestination {
	readonly label: string;
	readonly locale: SupportedLocale;
}

/**
 * Authoring guidance for cross-room [POST:] and [HANDOFF:] blocks: the source
 * conversation's language directive must not make the model write routed
 * content in the wrong destination language.
 */
export function routedLanguageInstruction(destinations: readonly RoutedLanguageDestination[]): string {
	const listed = destinations.map(
		(destination) => `${destination.label} -> ${destination.locale === "ko" ? "Korean (ko)" : "English (en)"}`,
	);
	const known = listed.length > 0 ? ` Known cross-language destinations: ${listed.join("; ")}.` : "";
	return `Cross-room routing language: [POST:] and [HANDOFF:] blocks are delivered to another conversation and must be written in that destination conversation's language, not this conversation's language.${known} Keep text outside routed blocks in this conversation's language.`;
}
