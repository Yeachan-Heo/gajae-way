export type SqlClassification = { readonly kind: "read" } | { readonly kind: "write"; readonly table: string };

interface Token {
	readonly value: string;
	readonly kind: "word" | "identifier" | "string" | "punctuation";
}

const CLASSIFY_CACHE_LIMIT = 4096;
const classifyCache = new Map<string, SqlClassification | null>();

function isWhitespace(code: number): boolean {
	return code === 32 || code === 9 || code === 10 || code === 13 || code === 12 || code === 11;
}

function isIdentifierStart(code: number): boolean {
	return (code >= 65 && code <= 90) || (code >= 97 && code <= 122) || code === 95 || code === 36 || code > 127;
}

function isIdentifierPart(code: number): boolean {
	return (
		(code >= 65 && code <= 90) ||
		(code >= 97 && code <= 122) ||
		(code >= 48 && code <= 57) ||
		code === 95 ||
		code === 36 ||
		code > 127
	);
}

function tokenize(sql: string): Token[] | undefined {
	const tokens: Token[] = [];
	const len = sql.length;
	for (let index = 0; index < len; ) {
		const code = sql.charCodeAt(index);
		if (isWhitespace(code)) {
			index++;
			continue;
		}
		if (code === 45 && sql.charCodeAt(index + 1) === 45) {
			index += 2;
			while (index < len) {
				const c = sql.charCodeAt(index);
				if (c === 10 || c === 13) break;
				index++;
			}
			continue;
		}
		if (code === 47 && sql.charCodeAt(index + 1) === 42) {
			const end = sql.indexOf("*/", index + 2);
			if (end === -1) return undefined;
			index = end + 2;
			continue;
		}
		if (code === 39 || code === 34 || code === 96) {
			const quote = sql[index]!;
			let segmentStart = ++index;
			let value = "";
			let closed = false;
			while (index < len) {
				if (sql.charCodeAt(index) === code) {
					if (sql.charCodeAt(index + 1) === code) {
						value += sql.slice(segmentStart, index) + quote;
						index += 2;
						segmentStart = index;
						continue;
					}
					value += sql.slice(segmentStart, index);
					index++;
					closed = true;
					break;
				}
				index++;
			}
			if (!closed) return undefined;
			tokens.push({ value, kind: code === 39 ? "string" : "identifier" });
			continue;
		}
		if (code === 91) {
			const end = sql.indexOf("]", index + 1);
			if (end === -1) return undefined;
			tokens.push({ value: sql.slice(index + 1, end), kind: "identifier" });
			index = end + 1;
			continue;
		}
		if (isIdentifierStart(code)) {
			const start = index++;
			while (index < len && isIdentifierPart(sql.charCodeAt(index))) index++;
			tokens.push({ value: sql.slice(start, index), kind: "word" });
			continue;
		}
		tokens.push({ value: sql[index]!, kind: "punctuation" });
		index++;
	}
	return tokens;
}

function keyword(token: Token | undefined, expected: string): boolean {
	return token?.kind === "word" && token.value.toUpperCase() === expected;
}

function isName(token: Token | undefined): token is Token {
	return token !== undefined && (token.kind === "word" || token.kind === "identifier");
}

function consumeBalanced(tokens: readonly Token[], start: number): number | undefined {
	if (tokens[start]?.value !== "(") return undefined;
	let depth = 0;
	for (let index = start; index < tokens.length; index++) {
		if (tokens[index]?.value === "(") depth++;
		else if (tokens[index]?.value === ")") {
			depth--;
			if (depth === 0) return index + 1;
			if (depth < 0) return undefined;
		}
	}
	return undefined;
}

function skipWithPrefix(tokens: readonly Token[]): number | undefined {
	if (!keyword(tokens[0], "WITH")) return 0;
	let index = 1;
	if (keyword(tokens[index], "RECURSIVE")) index++;
	for (;;) {
		if (!isName(tokens[index])) return undefined;
		index++;
		if (tokens[index]?.value === "(") {
			const afterColumns = consumeBalanced(tokens, index);
			if (afterColumns === undefined) return undefined;
			index = afterColumns;
		}
		if (!keyword(tokens[index], "AS")) return undefined;
		index++;
		if (keyword(tokens[index], "NOT") && keyword(tokens[index + 1], "MATERIALIZED")) index += 2;
		else if (keyword(tokens[index], "MATERIALIZED")) index++;
		const afterBody = consumeBalanced(tokens, index);
		if (afterBody === undefined) return undefined;
		index = afterBody;
		if (tokens[index]?.value !== ",") return index;
		index++;
	}
}

function targetTable(tokens: readonly Token[], start: number): { table: string; next: number } | undefined {
	const first = tokens[start];
	if (!isName(first)) return undefined;
	if (tokens[start + 1]?.value !== ".") return { table: first.value.toLowerCase(), next: start + 1 };
	if (first.value.toLowerCase() !== "main") return undefined;
	const table = tokens[start + 2];
	if (!isName(table) || tokens[start + 3]?.value === ".") return undefined;
	return { table: table.value.toLowerCase(), next: start + 3 };
}

/** Classifies only the D3 single-statement SQL subset; undefined means fail closed. */
export function classifySql(sql: string): SqlClassification | undefined {
	const cached = classifyCache.get(sql);
	if (cached !== undefined) return cached ?? undefined;
	const result = classifySqlUncached(sql);
	if (classifyCache.size >= CLASSIFY_CACHE_LIMIT) {
		const oldest = classifyCache.keys().next().value;
		if (oldest !== undefined) classifyCache.delete(oldest);
	}
	classifyCache.set(sql, result ?? null);
	return result;
}

function classifySqlUncached(sql: string): SqlClassification | undefined {
	const tokens = tokenize(sql);
	if (!tokens || tokens.length === 0) return undefined;
	let semicolonIndex = -1;
	for (let i = 0; i < tokens.length; i++) {
		if (tokens[i]!.value === ";") {
			if (semicolonIndex !== -1 || i !== tokens.length - 1) return undefined;
			semicolonIndex = i;
		}
	}
	if (semicolonIndex !== -1) tokens.pop();
	if (tokens.length === 0) return undefined;
	let parentheses = 0;
	for (const token of tokens) {
		if (token.value === "(") parentheses++;
		else if (token.value === ")" && --parentheses < 0) return undefined;
	}
	if (parentheses !== 0) return undefined;

	const commandIndex = skipWithPrefix(tokens);
	if (commandIndex === undefined) return undefined;
	const command = tokens[commandIndex];
	if (keyword(command, "SELECT") || keyword(command, "VALUES")) return { kind: "read" };

	let targetIndex: number | undefined;
	if (keyword(command, "INSERT")) {
		targetIndex = commandIndex + 1;
		if (keyword(tokens[targetIndex], "OR")) targetIndex += 2;
		if (!keyword(tokens[targetIndex], "INTO")) return undefined;
		targetIndex++;
	} else if (keyword(command, "REPLACE")) {
		targetIndex = commandIndex + 1;
		if (!keyword(tokens[targetIndex], "INTO")) return undefined;
		targetIndex++;
	} else if (keyword(command, "UPDATE")) {
		targetIndex = commandIndex + 1;
		if (keyword(tokens[targetIndex], "OR")) targetIndex += 2;
	} else if (keyword(command, "DELETE")) {
		targetIndex = commandIndex + 1;
		if (!keyword(tokens[targetIndex], "FROM")) return undefined;
		targetIndex++;
	} else {
		return undefined;
	}

	const target = targetTable(tokens, targetIndex);
	return target ? { kind: "write", table: target.table } : undefined;
}
