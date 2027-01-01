import { mkdir, readFile, rename, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { type OriginRef, originKey } from "@gajae-gateway/protocol";

interface PersistedRoute {
	readonly chatId: string;
	readonly messageThreadId?: number;
}

interface PersistedState {
	readonly updateId?: number;
	readonly lastRejection?: TelegramUpdateRejection;
	readonly topics?: Readonly<Record<string, { readonly parentId: string; readonly messageThreadId: number }>>;
	readonly routes?: Readonly<Record<string, PersistedRoute>>;
}

export interface TelegramReplyRoute extends PersistedRoute {}

export interface TelegramUpdateRejection {
	readonly updateId: number;
	readonly verb: "chat.send" | "engagement.reaction" | "engagement.callback";
	readonly code: "invalid_params" | "unauthorized";
}

const MAX_TELEGRAM_ROUTES = 100_000;
const MAX_TELEGRAM_TOPICS = 50_000;

/** Durable data Telegram cannot resolve again through its Bot API after restart. */
export class TelegramAdapterState {
	#updateId: number | undefined;
	#lastRejection: TelegramUpdateRejection | undefined;
	#topics = new Map<string, { parentId: string; messageThreadId: number }>();
	#routes = new Map<string, TelegramReplyRoute>();
	#saveQueue: Promise<void> = Promise.resolve();
	#savePending = false;

	private constructor(readonly path: string) {}

	static async load(home: string): Promise<TelegramAdapterState> {
		const state = new TelegramAdapterState(join(home, "adapter-telegram-state.json"));
		try {
			const parsed = JSON.parse(await readFile(state.path, "utf8")) as PersistedState;
			if (Number.isSafeInteger(parsed.updateId) && (parsed.updateId as number) >= 0) state.#updateId = parsed.updateId;
			const rejection = parsed.lastRejection;
			if (
				rejection &&
				Number.isSafeInteger(rejection.updateId) &&
				rejection.updateId >= 0 &&
				state.#updateId !== undefined &&
				rejection.updateId <= state.#updateId &&
				(rejection.verb === "chat.send" ||
					rejection.verb === "engagement.reaction" ||
					rejection.verb === "engagement.callback") &&
				(rejection.code === "invalid_params" ||
					(rejection.verb === "engagement.callback" && rejection.code === "unauthorized"))
			)
				state.#lastRejection = { updateId: rejection.updateId, verb: rejection.verb, code: rejection.code };
			for (const [key, topic] of Object.entries(parsed.topics ?? {})) {
				if (typeof topic.parentId === "string" && Number.isSafeInteger(topic.messageThreadId))
					state.#topics.set(key, { ...topic });
			}
			for (const [key, route] of Object.entries(parsed.routes ?? {})) {
				if (
					typeof route.chatId === "string" &&
					(route.messageThreadId === undefined || Number.isSafeInteger(route.messageThreadId))
				)
					state.#routes.set(key, { ...route });
			}
		} catch (error) {
			if ((error as NodeJS.ErrnoException).code !== "ENOENT")
				throw new Error(`Unable to read Telegram adapter state at ${state.path}`);
		}
		return state;
	}

	get updateId(): number | undefined {
		return this.#updateId;
	}

	get lastRejection(): TelegramUpdateRejection | undefined {
		return this.#lastRejection;
	}

	async acceptUpdate(updateId: number): Promise<boolean> {
		return this.#commitUpdate(updateId);
	}

	async rejectUpdate(
		updateId: number,
		verb: TelegramUpdateRejection["verb"],
		code?: "invalid_params",
	): Promise<boolean>;
	async rejectUpdate(
		updateId: number,
		verb: "engagement.callback",
		code: TelegramUpdateRejection["code"],
	): Promise<boolean>;
	async rejectUpdate(
		updateId: number,
		verb: TelegramUpdateRejection["verb"],
		code: TelegramUpdateRejection["code"] = "invalid_params",
	): Promise<boolean> {
		return this.#commitUpdate(updateId, { updateId, verb, code });
	}

	async #commitUpdate(updateId: number, rejection?: TelegramUpdateRejection): Promise<boolean> {
		if (!Number.isSafeInteger(updateId)) throw new Error("Telegram update_id must be a safe integer");
		if (this.#updateId !== undefined && updateId <= this.#updateId) return false;
		const previousUpdateId = this.#updateId;
		const previousRejection = this.#lastRejection;
		this.#updateId = updateId;
		if (rejection) this.#lastRejection = rejection;
		try {
			await this.save();
		} catch (error) {
			this.#updateId = previousUpdateId;
			this.#lastRejection = previousRejection;
			throw error;
		}
		return true;
	}

	async rememberOrigin(origin: OriginRef, messageThreadId?: number): Promise<void> {
		const route: TelegramReplyRoute = {
			chatId: origin.parentId ?? origin.conversationId,
			...(messageThreadId === undefined ? {} : { messageThreadId }),
		};
		const key = originKey(origin);
		const existingRoute = this.#routes.get(key);
		let changed =
			!existingRoute ||
			existingRoute.chatId !== route.chatId ||
			existingRoute.messageThreadId !== route.messageThreadId;
		this.#routes.delete(key);
		this.#routes.set(key, route);
		while (this.#routes.size > MAX_TELEGRAM_ROUTES) {
			const oldest = this.#routes.keys().next().value;
			if (oldest === undefined) break;
			this.#routes.delete(oldest);
		}
		if (origin.kind === "topic") {
			if (messageThreadId === undefined || !origin.parentId)
				throw new Error(`Telegram topic ${origin.conversationId} lacks reply routing data`);
			const existingTopic = this.#topics.get(origin.conversationId);
			if (
				!existingTopic ||
				existingTopic.parentId !== origin.parentId ||
				existingTopic.messageThreadId !== messageThreadId
			) {
				changed = true;
			}
			this.#topics.delete(origin.conversationId);
			this.#topics.set(origin.conversationId, { parentId: origin.parentId, messageThreadId });
			while (this.#topics.size > MAX_TELEGRAM_TOPICS) {
				const oldest = this.#topics.keys().next().value;
				if (oldest === undefined) break;
				this.#topics.delete(oldest);
			}
		}
		if (changed) await this.save();
	}

	routeFor(origin: OriginRef): TelegramReplyRoute | undefined {
		const known = this.#routes.get(originKey(origin));
		if (known) return known;
		if (origin.kind !== "topic") return undefined;
		const topic = this.#topics.get(origin.conversationId);
		return topic ? { chatId: topic.parentId, messageThreadId: topic.messageThreadId } : undefined;
	}

	async save(): Promise<void> {
		if (this.#savePending) {
			await this.#saveQueue;
		}
		this.#savePending = true;
		const run = this.#saveQueue.then(async () => {
			this.#savePending = false;
			await mkdir(dirname(this.path), { recursive: true });
			const payload: PersistedState = {
				...(this.#updateId === undefined ? {} : { updateId: this.#updateId }),
				...(this.#lastRejection === undefined ? {} : { lastRejection: this.#lastRejection }),
				topics: Object.fromEntries(this.#topics),
				routes: Object.fromEntries(this.#routes),
			};
			const temporary = `${this.path}.${process.pid}.${crypto.randomUUID()}.tmp`;
			await writeFile(temporary, `${JSON.stringify(payload)}\n`, { mode: 0o600 });
			await rename(temporary, this.path);
		});
		this.#saveQueue = run.catch(() => {});
		await run;
	}
}
