/**
 * System notice localization. Gateway-authored messages are detected based on
 * the conversation's most recent human message language and rendered in the
 * appropriate locale, falling back to the configured default.
 */

import { stripNonProse, stripNonProseForLocale } from "./conversation-language";

/** Supported locale codes. */
export type SupportedLocale = "en" | "ko";

/** Detect language from human-readable prose using Hangul ratio heuristic. */
export function detectLanguage(text: string): SupportedLocale | undefined {
	if (!text || text.trim().length === 0) return undefined;
	const readable = stripNonProseForLocale(text);
	if (readable.trim().length === 0) return undefined;
	// Quoted text is kept for quote-only messages, but foreign quoted prose must
	// not overrule the speaker's own unquoted language-bearing text.
	const unquoted = stripNonProse(text);
	const sample = /\p{L}/u.test(unquoted) ? unquoted : readable;

	// Count Hangul characters (Korean script) and ASCII/Latin characters (English)
	// Hangul syllables: AC00–D7A3 (19,968 characters)
	// Hangul jamo: 1100–11FF (pre-composed), 3130–318F (compatibility)
	let hangulCount = 0;
	let latinCount = 0;
	let totalCharCount = 0;

	for (const char of sample) {
		const code = char.charCodeAt(0);
		totalCharCount++;

		// Hangul syllables range
		if (code >= 0xac00 && code <= 0xd7a3) {
			hangulCount++;
		}
		// Hangul jamo ranges
		else if ((code >= 0x1100 && code <= 0x11ff) || (code >= 0x3130 && code <= 0x318f)) {
			hangulCount++;
		}
		// ASCII/Latin letters (A-Z, a-z)
		else if ((code >= 0x41 && code <= 0x5a) || (code >= 0x61 && code <= 0x7a)) {
			latinCount++;
		}
	}

	const hangulRatio = totalCharCount > 0 ? hangulCount / totalCharCount : 0;
	const latinRatio = totalCharCount > 0 ? latinCount / totalCharCount : 0;

	// If more than 10% of characters are Hangul, treat as Korean
	if (hangulRatio > 0.1) {
		return "ko";
	}

	// If more than 20% of characters are Latin/ASCII letters, treat as English
	// (Higher threshold to avoid false positives from mixed-language text)
	if (latinRatio > 0.2) {
		return "en";
	}

	return undefined;
}

/** Message catalog keyed by message ID. */
export interface MessageCatalog {
	readonly [key: string]: string;
}

/** English message catalog. */
export const EN_CATALOG: MessageCatalog = {
	"turn.held.unresolved":
		"[turn held] I could not confirm whether my answer to an earlier message finished, so I will not run it again. Newer messages continue in a fresh session; if that earlier answer still arrives, it will be posted here.",
	"turn.held.capacity": "[turn held] session hosts at capacity ({live}/{max} busy). Starting as soon as one frees.",
	"turn.held.broker_wedged":
		"[turn held] sdk unavailable / broker wedged since {since} ({why}; {failures}){exitDetails}. Retrying in the background.",
	"turn.held.broker_discovery_absent":
		"[turn held] sdk unavailable / broker discovery absent ({failures}){exitDetails}. Retrying in the background.",
	"turn.held.sdk_unavailable":
		"[turn held] sdk unavailable (broker daemon {verdict}; {failures}){exitDetails}. Retrying in the background.",
	"turn.completed.text_unrecoverable":
		"[turn completed] The session finished but its result text was not recoverable. Send the request again if you need the answer.",
	"turn.completed.internal_text_unrecoverable":
		"[turn completed] I couldn't recover the reply to an internal update. Ask for a status check before repeating any work.",
	"turn.completed.text_pending":
		"[turn completed] The session finished, but its answer has not reached me yet. I am still looking for it and will post it here once it arrives.",
	"turn.completed.text_lost":
		"[turn completed] I could not retrieve that session's answer, so it will not be posted. Send the request again if you still need it.",
	"notice.agent_run":
		"[Gateway notice] The runtime started one or more runs on its own (background job / subagent results) since your last reply that reached this conversation. Text you wrote in those runs was NOT delivered, except replies you gave to user messages. If anything the user should see is still undelivered, send it now in full; otherwise reply [SILENT].",
	"notice.limit_resume":
		"[Gateway notice] The usage limit that cut off your work in this conversation has reset. Continue the requests you had not finished. First check what is already done and do not repeat it. If nothing is left to do or report, reply [SILENT].",
	"turn.limit.resuming":
		"[turn failed] The Claude 5-hour usage limit was reached. I will continue this by myself in {wait}. Sending a new message, /stop, or /new cancels that.",
	"turn.limit.reached":
		"[turn failed] The Claude usage limit was reached, so this message was not fully answered. The limit resets at {at}; send it again after that.",
	"watch.registered":
		"Watching {target} for its next human message until {expiresAt}. The reason is stored with this watch but not copied to other conversations.",
	"watch.failure": "Watch for {target} failed: {reason}. No watch was registered.",
	"wake.failure": "Wake for {target} failed: {reason}. Nothing was sent there.",
	"handoff.pointer":
		"Moved to {targetLabel}: this work belongs to that conversation, and the follow-up continues there.",
	"handoff.failure":
		"Handoff to {target} failed: {reason}. Nothing was sent there; the work stays in this conversation.",
};

/** Korean message catalog. */
export const KO_CATALOG: MessageCatalog = {
	"turn.held.unresolved":
		"[턴 보류됨] 이전 메시지에 대한 답변이 완료되었는지 확인할 수 없어서 다시 실행하지 않았습니다. 새로운 메시지는 새 세션에서 계속됩니다. 이전 답변이 나중에 도착하면 여기에 게시될 것입니다.",
	"turn.held.capacity": "[턴 보류됨] 세션 호스트 용량 초과 ({live}/{max} 바쁨). 하나가 해제되는 대로 시작합니다.",
	"turn.held.broker_wedged":
		"[턴 보류됨] SDK 사용 불가 / 브로커 멈춤 {since} 이후 ({why}; {failures}){exitDetails}. 백그라운드에서 재시도 중입니다.",
	"turn.held.broker_discovery_absent":
		"[턴 보류됨] SDK 사용 불가 / 브로커 검색 없음 ({failures}){exitDetails}. 백그라운드에서 재시도 중입니다.",
	"turn.held.sdk_unavailable":
		"[턴 보류됨] SDK 사용 불가 (브로커 데몬 {verdict}; {failures}){exitDetails}. 백그라운드에서 재시도 중입니다.",
	"turn.completed.text_unrecoverable":
		"[턴 완료됨] 세션이 완료되었지만 결과 텍스트를 복구할 수 없습니다. 필요하면 요청을 다시 보내십시오.",
	"turn.completed.internal_text_unrecoverable":
		"[턴 완료됨] 내부 업데이트에 대한 회신을 복구할 수 없습니다. 작업을 반복하기 전에 상태 확인을 요청하십시오.",
	"turn.completed.text_pending":
		"[턴 완료됨] 세션이 완료되었지만 아직 답변이 도착하지 않았습니다. 계속 찾고 있으며 도착하면 여기에 게시하겠습니다.",
	"turn.completed.text_lost":
		"[턴 완료됨] 해당 세션의 답변을 가져올 수 없어 게시하지 않겠습니다. 필요하면 요청을 다시 보내 주세요.",
	"notice.agent_run":
		"[게이트웨이 알림] 마지막 회신 이후 런타임이 자체적으로 하나 이상의 실행을 시작했습니다(백그라운드 작업/서브에이전트 결과). 이러한 실행에서 작성한 텍스트는 사용자 메시지에 대한 회신을 제외하고는 전달되지 않았습니다. 사용자가 여전히 볼 수 있어야 하는 것이 아직 전달되지 않았다면 지금 전체 내용으로 보내십시오. 그렇지 않으면 [SILENT]로 회신하십시오.",
	"notice.limit_resume":
		"[게이트웨이 알림] 이 대화의 작업을 중단시킨 사용량 한도가 초기화되었습니다. 끝내지 못한 요청을 이어서 진행하십시오. 먼저 이미 끝낸 일을 확인하고 반복하지 마십시오. 남은 일도 알릴 내용도 없으면 [SILENT]로 회신하십시오.",
	"turn.limit.resuming":
		"[turn failed] Claude 5시간 사용량 한도에 도달했습니다. {wait} 뒤에 자동으로 이어서 진행합니다. 새 메시지나 /stop, /new를 보내면 취소됩니다.",
	"turn.limit.reached":
		"[turn failed] Claude 사용량 한도에 도달해 이 메시지에 끝까지 답하지 못했습니다. 한도는 {at}에 초기화됩니다. 그 후 다시 보내 주세요.",
	"watch.registered":
		"{target}를 모니터링하고 {expiresAt}까지 다음 사람 메시지를 기다립니다. 이유는 이 감시와 함께 저장되지만 다른 대화에 복사되지 않습니다.",
	"watch.failure": "{target}에 대한 감시 실패: {reason}. 감시가 등록되지 않았습니다.",
	"wake.failure": "{target}에 대한 웨이크 실패: {reason}. 아무것도 그곳으로 전송되지 않았습니다.",
	"handoff.pointer": "{targetLabel}로 이동됨: 이 작업은 해당 대화에 속하고 후속 작업은 그곳에서 계속됩니다.",
	"handoff.failure":
		"{target}로의 핸드오프 실패: {reason}. 아무것도 그곳으로 전송되지 않았고 작업은 이 대화에서 유지됩니다.",
};

/**
 * Message ids of terminal-result fallback notices rendered by older versions.
 * Detection goes through every supported locale catalog so localized and
 * internal notices keep their provenance without matching one literal string.
 */
export const TERMINAL_FALLBACK_NOTICE_MESSAGE_IDS = [
	"turn.completed.text_unrecoverable",
	"turn.completed.internal_text_unrecoverable",
] as const;

const TERMINAL_FALLBACK_NOTICE_TEXTS: ReadonlySet<string> = new Set(
	[EN_CATALOG, KO_CATALOG]
		.flatMap((catalog) => TERMINAL_FALLBACK_NOTICE_MESSAGE_IDS.map((messageId) => catalog[messageId]))
		.filter((text): text is string => typeof text === "string"),
);

/** True when the rendered text is any supported locale's terminal fallback notice. */
export function isLegacyTerminalFallbackNotice(text: string | undefined | null): boolean {
	return typeof text === "string" && TERMINAL_FALLBACK_NOTICE_TEXTS.has(text);
}

/**
 * Gateway-authored language-withholding notices persisted by versions before
 * the outbound language guard was removed (#1061). Detection exists only so
 * upgrade recovery never mirrors an old notice as a summon answer; current
 * versions never render these notices.
 */
const LEGACY_LANGUAGE_WITHHELD_NOTICE_TEXTS: ReadonlySet<string> = new Set([
	"[Language guard] A reply was withheld because it was not written in the conversation language. Please ask again if you still need it.",
	"[Language guard] A post to another conversation was withheld because it was not written in the destination conversation's language. Please ask again if you still need it.",
	"[언어 가드] 응답이 대화 언어(한국어)로 작성되지 않아 전송을 보류했습니다. 필요하면 다시 요청해 주세요.",
	"[언어 가드] 다른 대화로 보내려던 게시물이 대상 대화의 언어(한국어)로 작성되지 않아 전송을 보류했습니다. 필요하면 다시 요청해 주세요.",
]);

/** True when the text is a legacy language-withholding notice from an older gateway version. */
export function isLanguageWithheldNotice(text: string | undefined | null): boolean {
	return typeof text === "string" && LEGACY_LANGUAGE_WITHHELD_NOTICE_TEXTS.has(text);
}

/** Get a catalog for the given locale, with English as fallback. */
function getCatalog(locale: SupportedLocale | undefined): MessageCatalog {
	if (locale === "ko") return KO_CATALOG;
	return EN_CATALOG;
}

/** Render a message from the catalog with variable substitution. */
function renderMessage(catalog: MessageCatalog, messageId: string, vars: Record<string, string> = {}): string {
	const template = catalog[messageId] ?? EN_CATALOG[messageId] ?? messageId;

	return template.replace(/\{([^{}]+)\}/g, (placeholder, key: string) =>
		Object.hasOwn(vars, key) ? vars[key] : placeholder,
	);
}

/**
 * Localization resolver that selects locale based on detected language from
 * the conversation's most recent message, falling back to configured default.
 */
export class LocalizationResolver {
	#defaultLocale: SupportedLocale;

	constructor(defaultLocale: SupportedLocale = "en") {
		this.#defaultLocale = defaultLocale;
	}

	/** Update the default locale (called when config reloads). */
	setDefaultLocale(locale: SupportedLocale): void {
		this.#defaultLocale = locale;
	}

	/** Get the effective locale for a message. */
	private getEffectiveLocale(lastHumanMessage: string | undefined): SupportedLocale {
		if (!lastHumanMessage) return this.#defaultLocale;

		const detected = detectLanguage(lastHumanMessage);
		return detected ?? this.#defaultLocale;
	}

	/** Effective locale for a conversation from its latest human message, falling back to the configured default. */
	resolveLocale(lastHumanMessage?: string): SupportedLocale {
		return this.getEffectiveLocale(lastHumanMessage);
	}

	/** Render a message with optional language detection. */
	render(messageId: string, vars?: Record<string, string>, lastHumanMessage?: string): string {
		const locale = this.getEffectiveLocale(lastHumanMessage);
		return this.renderForLocale(messageId, locale, vars);
	}

	/** Render a message in an already-resolved locale, keeping an authoring/publication contract stable. */
	renderForLocale(messageId: string, locale: SupportedLocale, vars?: Record<string, string>): string {
		return renderMessage(getCatalog(locale), messageId, vars);
	}
}
