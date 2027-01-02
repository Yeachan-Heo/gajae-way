import { expect, test } from "bun:test";
import { redactHistoricalAttachments } from "../src/server/attachment-scope";

test("historical attachment lines lose their url but keep kind, name and size", () => {
	const body =
		"look at this\n[image · IMG_1790.png · 217.3 KB · https://cdn.discordapp.com/attachments/1/2/IMG_1790.png?ex=1&is=2]";
	expect(redactHistoricalAttachments(body)).toBe(
		"look at this\n[image · IMG_1790.png · 217.3 KB · past attachment; not part of this message, do not fetch]",
	);
});

test("every attachment kind and a voice message are redacted, several per body", () => {
	const body = [
		"[voice message · 4.2s · 12 KB · https://cdn.discordapp.com/a.ogg]",
		"[video · clip.mp4 · 3.1 MB · https://cdn.discordapp.com/b.mp4]",
		"[file · https://cdn.discordapp.com/c.bin]",
		"[+2 more attachments]",
	].join("\n");
	expect(redactHistoricalAttachments(body)).toBe(
		[
			"[voice message · 4.2s · 12 KB · past attachment; not part of this message, do not fetch]",
			"[video · clip.mp4 · 3.1 MB · past attachment; not part of this message, do not fetch]",
			"[file · past attachment; not part of this message, do not fetch]",
			"[+2 more attachments]",
		].join("\n"),
	);
});

test("a Slack attachment keeps its file id when its url is redacted from history", () => {
	const body =
		"[image · image.png · id F0C8P71RK54 · 120 KB · https://files.slack.com/files-pri/T1-F0C8P71RK54/image.png]";
	expect(redactHistoricalAttachments(body)).toBe(
		"[image · image.png · id F0C8P71RK54 · 120 KB · past attachment; not part of this message, do not fetch]",
	);
});

test("a file saved on this host loses its path and keeps its id", () => {
	const path = "/srv/home [x]/adapters/slack/inbound-files/F0C8P71RK54/report.pdf";
	const body = `read this\n[file · report.pdf · id F0C8P71RK54 · 12 KB · https://files.slack.com/report.pdf]\n[file saved · id F0C8P71RK54 · ${path}]\n[file not saved · id F0C8P71RK55 · the download failed]\nthanks`;
	const redacted = redactHistoricalAttachments(body);
	expect(redacted).toBe(
		[
			"read this",
			"[file · report.pdf · id F0C8P71RK54 · 12 KB · past attachment; not part of this message, do not fetch]",
			"[file saved · id F0C8P71RK54 · past attachment; not part of this message, do not fetch]",
			"[file not saved · id F0C8P71RK55 · the download failed]",
			"thanks",
		].join("\n"),
	);
	expect(redactHistoricalAttachments(redacted)).toBe(redacted);
});

test("plain urls and prose stay untouched", () => {
	const body = "see https://example.com/page and [not an attachment] and image: foo.png";
	expect(redactHistoricalAttachments(body)).toBe(body);
});

test("native image descriptions without URLs are marked as historical and remain idempotent", () => {
	for (const body of [
		"[image · image.png · id F01234567 · 12 KB]",
		"[image · 12 KB · included as a native image input]",
		"[image · 12 KB · /private/attachments/photo.jpg]",
	]) {
		const historical = redactHistoricalAttachments(body);
		expect(historical).toContain("past attachment; not part of this message, do not fetch");
		expect(historical).not.toContain("included as a native image input");
		expect(historical).not.toContain("/private/attachments");
		expect(redactHistoricalAttachments(historical)).toBe(historical);
	}
});

test("a closing bracket in an attachment filename cannot leave its url in history", () => {
	const body =
		"look\n[image · report].pdf · 12 KB · https://cdn.discordapp.com/attachments/1/2/report.pdf?ex=secret&is=token]";
	const redacted = redactHistoricalAttachments(body);
	expect(redacted).toBe(
		"look\n[image · report].pdf · 12 KB · past attachment; not part of this message, do not fetch]",
	);
	expect(redacted).not.toContain("https://");
	expect(redacted).not.toContain("ex=secret");
	expect(redactHistoricalAttachments(redacted)).toBe(redacted);
});

test("a newline in an attachment filename cannot escape historical url redaction", () => {
	const body =
		"[file · line\nbreak.pdf · 12 KB · https://files.slack.com/files-pri/T1-F0CLIP0001/line.pdf?token=secret]";
	const redacted = redactHistoricalAttachments(body);
	expect(redacted).toBe("[file · line\nbreak.pdf · 12 KB · past attachment; not part of this message, do not fetch]");
	expect(redacted).not.toContain("https://");
	expect(redacted).not.toContain("token=secret");
	expect(redactHistoricalAttachments(redacted)).toBe(redacted);
});

test("a newline after a closing-bracket filename still redacts its metadata tail", () => {
	const body = "[file · report]\nsecret.pdf · 12 KB · https://cdn.discordapp.com/attachments/1/2/secret.pdf?ex=secret]";
	const redacted = redactHistoricalAttachments(body);
	expect(redacted).not.toContain("https://");
	expect(redacted).not.toContain("ex=secret");
	expect(redacted).toContain("past attachment; not part of this message, do not fetch");
	expect(redactHistoricalAttachments(redacted)).toBe(redacted);
});

test("urls inside attachment filenames are removed with the historical attachment url", () => {
	const body =
		"[image · https://evil.example/tracker.png?pixel=1 · 12 KB · https://cdn.discordapp.com/attachments/1/2/real.png?ex=secret]";
	const redacted = redactHistoricalAttachments(body);
	expect(redacted).toBe("[image · 12 KB · past attachment; not part of this message, do not fetch]");
	expect(redacted).not.toContain("http");
	expect(redacted).not.toContain("pixel=1");
	expect(redacted).not.toContain("ex=secret");
});

test("malformed attachment names are redacted across Slack, Telegram and voice formats", () => {
	const cases = [
		[
			"[image · shot].png · id F0C8P71RK54 · 120 KB · https://files.slack.com/files-pri/T1-F0C8P71RK54/shot.png]",
			"[image · shot].png · id F0C8P71RK54 · 120 KB · past attachment; not part of this message, do not fetch]",
		],
		[
			"[file · report].pdf · 12 KB · /h/attachments/report].pdf]",
			"[file · report].pdf · 12 KB · past attachment; not part of this message, do not fetch]",
		],
		[
			"[voice message · 4.2s\nmalicious · https://cdn.discordapp.com/a.ogg?ex=secret]",
			"[voice message · 4.2s\nmalicious · past attachment; not part of this message, do not fetch]",
		],
	];
	for (const [body, expected] of cases) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toBe(expected);
		expect(redacted).not.toContain("https://");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

const PAST_ATTACHMENT = "past attachment; not part of this message, do not fetch";

test("closed attachment markers keep their trailing prose and later lines across formats", () => {
	const cases = [
		[
			"Use [image] for the icon; docs: https://example.com/spec\n[image · shot.png · 12 KB · https://cdn.discordapp.com/attachments/1/2/shot.png?ex=secret]",
			"Use [image] for the icon; docs: https://example.com/spec\n[image · shot.png · 12 KB · past attachment; not part of this message, do not fetch]",
		],
		[
			`[image · shot.png · id F0C8P71RK54 · 120 KB · https://files.slack.com/files-pri/T1-F0C8P71RK54/shot.png] for the icon; docs: https://example.com/spec\n[file · notes.pdf · id F0C8P71RK55 · 12 KB · https://files.slack.com/files-pri/T1-F0C8P71RK55/notes.pdf]`,
			`[image · shot.png · id F0C8P71RK54 · 120 KB · ${PAST_ATTACHMENT}] for the icon; docs: https://example.com/spec\n[file · notes.pdf · id F0C8P71RK55 · 12 KB · ${PAST_ATTACHMENT}]`,
		],
		[
			`[file · report.pdf · 12 KB · /h/attachments/report.pdf] for the docs: https://example.com/spec\n[image · shot.png · 122.1 KB · /h/attachments/shot.jpg]`,
			`[file · report.pdf · 12 KB · ${PAST_ATTACHMENT}] for the docs: https://example.com/spec\n[image · shot.png · 122.1 KB · ${PAST_ATTACHMENT}]`,
		],
		[
			`[voice message · 4.2s · 12 KB · https://cdn.discordapp.com/a.ogg?ex=secret] for the meeting; docs: https://example.com/spec\n[transcription unavailable · provider_error]`,
			`[voice message · 4.2s · 12 KB · ${PAST_ATTACHMENT}] for the meeting; docs: https://example.com/spec\n[transcription unavailable · provider_error]`,
		],
	];
	for (const [body, expected] of cases) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toBe(expected);
		expect(redacted).toContain("docs: https://example.com/spec");
		expect(redacted).not.toContain("ex=secret");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("malformed attachment names hide urls without swallowing text after the marker", () => {
	const cases = [
		[
			`Use [image · report].pdf · 12 KB · https://cdn.discordapp.com/attachments/1/2/report.pdf?ex=secret] for the spec; docs: https://example.com/spec\n[file · notes.txt · 12 KB · https://cdn.discordapp.com/attachments/1/2/notes.txt?ex=secret2]`,
			`Use [image · report].pdf · 12 KB · ${PAST_ATTACHMENT}] for the spec; docs: https://example.com/spec\n[file · notes.txt · 12 KB · ${PAST_ATTACHMENT}]`,
		],
		[
			`Use [image · shot].png · id F0C8P71RK54 · 120 KB · https://files.slack.com/files-pri/T1-F0C8P71RK54/shot.png?token=secret] docs: https://example.com/spec\n[voice message · 4.3s · id F0CLIP0001 · 70.1 KB · https://files.slack.com/files-pri/T1-F0CLIP0001/clip.webm?token=secret]`,
			`Use [image · shot].png · id F0C8P71RK54 · 120 KB · ${PAST_ATTACHMENT}] docs: https://example.com/spec\n[voice message · 4.3s · id F0CLIP0001 · 70.1 KB · ${PAST_ATTACHMENT}]`,
		],
		[
			`Use [file · report].pdf · 12 KB · /h/attachments/report].pdf] docs: https://example.com/spec\n[image · photo.png · 12 KB · /h/photo.png]`,
			`Use [file · report].pdf · 12 KB · ${PAST_ATTACHMENT}] docs: https://example.com/spec\n[image · photo.png · 12 KB · ${PAST_ATTACHMENT}]`,
		],
		[
			`[voice message · 4.2s\nmalicious · https://cdn.discordapp.com/a.ogg?ex=secret] for the meeting; docs: https://example.com/spec\n[no speech · 노크 소리]`,
			`[voice message · 4.2s\nmalicious · ${PAST_ATTACHMENT}] for the meeting; docs: https://example.com/spec\n[no speech · 노크 소리]`,
		],
	];
	for (const [body, expected] of cases) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toBe(expected);
		expect(redacted).toContain("docs: https://example.com/spec");
		expect(redacted).not.toContain("secret");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("escaped attachment metadata keeps escaped boundary characters inside the marker", () => {
	const body = `[image · report\\].pdf\\nhttps://evil.example/tracker.png?pixel=1 · 12 KB · https://cdn.discordapp.com/attachments/1/2/report.pdf?ex=secret] for docs: https://example.com/spec\nnext line`;
	const redacted = redactHistoricalAttachments(body);
	expect(redacted).toBe(
		`[image · report\\].pdf\\n · 12 KB · ${PAST_ATTACHMENT}] for docs: https://example.com/spec\nnext line`,
	);
	expect(redacted).not.toContain("evil.example");
	expect(redacted).not.toContain("ex=secret");
	expect(redacted).toContain("next line");
	expect(redactHistoricalAttachments(redacted)).toBe(redacted);
});

test("legacy attachment names with brackets, newlines, and urls never expose the url", () => {
	for (const body of [
		"[file · report] https://evil.example/tracker.png?pixel=1] for docs: https://example.com/spec\nnext line",
		"[file · line\nhttps://evil.example/tracker.png?pixel=1] for docs: https://example.com/spec\nnext line",
	]) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).not.toContain("evil.example");
		expect(redacted).not.toContain("pixel=1");
		expect(redacted).toContain("for docs: https://example.com/spec");
		expect(redacted).toContain("next line");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("a complete attachment description preserves bracketed prose that follows a url", () => {
	const cases = [
		[
			"[image · photo.png · 12 KB · https://cdn.example/a.png] docs: https://example.com/spec [required]",
			`[image · photo.png · 12 KB · ${PAST_ATTACHMENT}] docs: https://example.com/spec [required]`,
		],
		[
			"[file · report.pdf · 12 KB · /h/attachments/report.pdf] see https://example.com/spec [notes] and [more]",
			`[file · report.pdf · 12 KB · ${PAST_ATTACHMENT}] see https://example.com/spec [notes] and [more]`,
		],
		[
			"[voice message · 4.2s · 12 KB · https://cdn.example/a.ogg] transcript: https://example.com/spec [review]",
			`[voice message · 4.2s · 12 KB · ${PAST_ATTACHMENT}] transcript: https://example.com/spec [review]`,
		],
	];
	for (const [body, expected] of cases) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toBe(expected);
		expect(redacted).toContain("https://example.com/spec");
		expect(redacted).not.toContain("cdn.example");
		expect(redacted).not.toContain("/h/attachments");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("a bare [image] marker inside prose keeps bracketed prose and urls untouched", () => {
	const body =
		"Use [image] for the icon; docs: https://example.com/spec [required]\n[image · shot.png · 12 KB · https://cdn.example/shot.png]";
	const redacted = redactHistoricalAttachments(body);
	expect(redacted).toBe(
		`Use [image] for the icon; docs: https://example.com/spec [required]\n[image · shot.png · 12 KB · ${PAST_ATTACHMENT}]`,
	);
	expect(redacted).toContain("https://example.com/spec");
	expect(redacted).not.toContain("cdn.example");
	expect(redactHistoricalAttachments(redacted)).toBe(redacted);
});

test("multiple inline attachment markers are each redacted without eating bracketed prose", () => {
	const cases = [
		[
			"[image · photo.png · 12 KB · https://cdn.example/a.png] [image · second.png · 1.5 MB · https://cdn.example/b.png] docs: https://example.com/spec [required]",
			`[image · photo.png · 12 KB · ${PAST_ATTACHMENT}] [image · second.png · 1.5 MB · ${PAST_ATTACHMENT}] docs: https://example.com/spec [required]`,
		],
		[
			"[image · photo.png · 12 KB · https://cdn.example/a.png][image · second.png · 1.5 MB · https://cdn.example/b.png] docs: https://example.com/spec [required]",
			`[image · photo.png · 12 KB · ${PAST_ATTACHMENT}][image · second.png · 1.5 MB · ${PAST_ATTACHMENT}] docs: https://example.com/spec [required]`,
		],
	];
	for (const [body, expected] of cases) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toBe(expected);
		expect(redacted).toContain("https://example.com/spec");
		expect(redacted).not.toContain("cdn.example");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("legacy unescaped attachment records still fail closed around bracketed prose", () => {
	const preserveDocs = [
		[
			"[image · report].pdf · 12 KB · https://evil.example/attachments/report.pdf?ex=secret] docs: https://example.com/spec [required]",
			`[image · report].pdf · 12 KB · ${PAST_ATTACHMENT}] docs: https://example.com/spec [required]`,
		],
		[
			"[image · https://evil.example/tracker.png?pixel=1].png · 12 KB · https://cdn.example/real.png?ex=secret] docs: https://example.com/spec [required]",
			`[image · 12 KB · ${PAST_ATTACHMENT}] docs: https://example.com/spec [required]`,
		],
		[
			"[file · line\nbreak].pdf · 12 KB · https://cdn.example/real.pdf?ex=secret] docs: https://example.com/spec [required]",
			`[file · line\nbreak].pdf · 12 KB · ${PAST_ATTACHMENT}] docs: https://example.com/spec [required]`,
		],
	];
	for (const [body, expected] of preserveDocs) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toBe(expected);
		expect(redacted).toContain("https://example.com/spec");
		expect(redacted).not.toMatch(/evil\.example|cdn\.example|pixel=1|ex=secret/);
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
	for (const body of [
		"[file · report] https://evil.example/tracker.png?pixel=1] docs: https://example.com/spec [required]",
		"[file · https://evil.example/tracker.png?pixel=1] copy https://cdn.example/real.png?ex=secret] docs: https://example.com/spec [required]",
		"[file · line\nhttps://evil.example/tracker.png?pixel=1] docs: https://example.com/spec [required]",
		"[file · line\nbreak].pdf https://evil.example/tracker.png?pixel=1] docs: https://example.com/spec [required]",
	]) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toContain(PAST_ATTACHMENT);
		expect(redacted).not.toMatch(/evil\.example|cdn\.example|pixel=1|ex=secret/);
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("url-free complete attachment descriptions preserve following prose and later links", () => {
	const cases = [
		[
			"[image · photo.png · 12 KB]\nSee docs [https://example.com/spec]",
			`[image · photo.png · 12 KB · ${PAST_ATTACHMENT}]\nSee docs [https://example.com/spec]`,
		],
		[
			"[image · photo.png · 12 KB] See docs [https://example.com/spec]",
			`[image · photo.png · 12 KB · ${PAST_ATTACHMENT}] See docs [https://example.com/spec]`,
		],
		[
			"[image · photo.png · id F01234567 · 12 KB]\ndocs: https://example.com/spec [required]",
			`[image · photo.png · id F01234567 · 12 KB · ${PAST_ATTACHMENT}]\ndocs: https://example.com/spec [required]`,
		],
		[
			"[file · report.pdf · 12 KB · /h/attachments/report.pdf]\n[guide](https://example.com/guide)",
			`[file · report.pdf · 12 KB · ${PAST_ATTACHMENT}]\n[guide](https://example.com/guide)`,
		],
		[
			"[image · 12 KB · included as a native image input]\nhello team\nsee https://example.com/spec [required] ok",
			`[image · 12 KB · ${PAST_ATTACHMENT}]\nhello team\nsee https://example.com/spec [required] ok`,
		],
	];
	for (const [body, expected] of cases) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toBe(expected);
		expect(redacted).toContain("https://example.com/");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("text after a complete attachment marker stays byte-for-byte across following lines", () => {
	const attachment = "[image · a.png · 12 KB · https://cdn.example/a.png]";
	const expectedAttachment = `[image · a.png · 12 KB · ${PAST_ATTACHMENT}]`;
	const suffixes = [
		" docs: https://example.com/spec [required]",
		"\ndocs: https://example.com/spec [required]",
		"\nhello team\nmore text\nsee https://example.com/spec [required] ok",
		"\n[guide](https://example.com/guide)",
	];
	for (const suffix of suffixes) {
		const redacted = redactHistoricalAttachments(`${attachment}${suffix}`);
		expect(redacted).toBe(`${expectedAttachment}${suffix}`);
		expect(redacted).not.toContain("cdn.example");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});

test("unescaped legacy attachment records with brackets and newlines never expose the url", () => {
	for (const body of [
		"[file · bad]\nname].pdf · 9 KB · https://cdn.example/s.pdf]",
		"[file · bad\nbracket].pdf https://cdn.example/s.pdf]",
		"[file · x] y.pdf · 9 KB · https://cdn.example/s.pdf]",
	]) {
		const redacted = redactHistoricalAttachments(body);
		expect(redacted).toContain(PAST_ATTACHMENT);
		expect(redacted).not.toContain("cdn.example/s.pdf");
		expect(redacted).not.toContain("https://cdn.example");
		expect(redactHistoricalAttachments(redacted)).toBe(redacted);
	}
});
