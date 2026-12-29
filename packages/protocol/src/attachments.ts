/**
 * Escapes untrusted attachment metadata fields so the bracketed description
 * `[kind · name · size · url]` has exactly one unescaped closing bracket.
 *
 * Names come from chat platforms and may contain `]`, newlines, or backslashes;
 * leaving them raw makes a replayed history description indistinguishable from
 * trailing prose. Escaped characters stay escaped in the historical marker so
 * redaction is idempotent and keeps the same boundary on every pass.
 */
export function escapeAttachmentField(value: string): string {
	return value.replace(/[\\\]\r\n]/g, (character) => {
		switch (character) {
			case "\\":
				return "\\\\";
			case "]":
				return "\\]";
			case "\r":
				return "\\r";
			default:
				return "\\n";
		}
	});
}
