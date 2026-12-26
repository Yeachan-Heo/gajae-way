import { AsyncLocalStorage } from "node:async_hooks";

/**
 * Sweep-scope SDK CLI reads allowed in flight process-wide. Periodic recovery,
 * reconciliation and observer sweeps are background work: before this bound a
 * gateway restart fanned one `gjc` child out per origin (16-18 concurrent
 * children measured), each a full runtime process.
 */
export const SWEEP_READ_CONCURRENCY = 1;
/**
 * How long a sweep driver waits for an origin's mailbox to start the origin's
 * sweep unit. A mailbox still busy after this is deferred to the next sweep:
 * the driver never waits behind a running turn.
 */
export const SWEEP_MAILBOX_WAIT_MS = 2_000;
/** Default bound for a sweep-scope CLI read that brings none; a caller's own budget is kept. */
export const SWEEP_READ_TIMEOUT_MS = 10_000;
/**
 * A persona sweep unit running this long is logged (`sweep_unit_slow`). A unit
 * is the origin's existing sequential recovery chain, so it is never cut off
 * mid-way (that would apply half of an authority decision); its length is
 * bounded by its reads, each a single sweep read with its own bound.
 */
export const SWEEP_UNIT_SLOW_MS = 10_000;

interface SweepScope {
	readonly limiter: SweepLimiter;
	/** The persona sweep turn of this unit (held until the unit ends or hands it on). */
	readonly turn?: SweepTurn;
	/** Deadline (ms) for acquiring the shared read slot in this scope, when set. */
	readonly slotAcquireTimeoutMs?: number;
}

/** A shared sweep read slot was not acquired before its optional acquisition deadline. */
export class SweepSlotTimeoutError extends Error {
	constructor(readonly timeoutMs: number) {
		super(`sweep read slot was not acquired within ${timeoutMs}ms`);
		this.name = "SweepSlotTimeoutError";
	}
}

const scope = new AsyncLocalStorage<SweepScope>();

/**
 * How many priority grants in a row may pass over a waiting ordinary sweep
 * read, so lane, monitor and work-observer reads still progress while persona
 * units read back to back.
 */
const PRIORITY_RUN = 8;

/**
 * FIFO counting slot with two waiter classes: priority waiters are served
 * first, except that an ordinary waiter is served after PRIORITY_RUN priority
 * grants passed it over, so neither class can starve the other.
 */
type SlotWaiter = { readonly grant: () => void; cancelled?: boolean };

class WaiterQueue {
	#items: Array<SlotWaiter | undefined> = [];
	#head = 0;
	#live = 0;

	get size(): number {
		return this.#live;
	}

	push(waiter: SlotWaiter): void {
		this.#items.push(waiter);
		this.#live++;
	}

	cancel(waiter: SlotWaiter): void {
		if (waiter.cancelled) return;
		waiter.cancelled = true;
		this.#live--;
		this.#compactIfEmpty();
	}

	shift(): SlotWaiter | undefined {
		while (this.#head < this.#items.length) {
			const waiter = this.#items[this.#head];
			this.#items[this.#head++] = undefined;
			if (waiter && !waiter.cancelled) {
				this.#live--;
				this.#compact();
				return waiter;
			}
		}
		this.#items.length = 0;
		this.#head = 0;
		this.#live = 0;
		return undefined;
	}

	#compact(): void {
		if (this.#head > 64 && this.#head * 2 >= this.#items.length) {
			this.#items = this.#items.slice(this.#head);
			this.#head = 0;
		}
	}

	#compactIfEmpty(): void {
		if (this.#live === 0) {
			this.#items.length = 0;
			this.#head = 0;
		}
	}
}

class Slot {
	#available: number;
	readonly #waiting = new WaiterQueue();
	readonly #priority = new WaiterQueue();
	#passedOver = 0;

	constructor(capacity: number) {
		this.#available = capacity;
	}

	get waiting(): boolean {
		return this.#priority.size > 0 || this.#waiting.size > 0;
	}

	tryAcquire(): boolean {
		if (this.#available <= 0) return false;
		this.#available--;
		return true;
	}

	acquire(lane: "ordinary" | "priority" = "ordinary", timeoutMs?: number): Promise<void> {
		if (this.#available > 0) {
			this.#available--;
			return Promise.resolve();
		}
		const queue = lane === "priority" ? this.#priority : this.#waiting;
		return new Promise<void>((resolve, reject) => {
			let timer: ReturnType<typeof setTimeout> | undefined;
			const waiter: SlotWaiter = {
				grant: () => {
					clearTimeout(timer);
					resolve();
				},
			};
			if (timeoutMs !== undefined) {
				timer = setTimeout(
					() => {
						queue.cancel(waiter);
						reject(new SweepSlotTimeoutError(timeoutMs));
					},
					Math.max(0, timeoutMs),
				);
			}
			queue.push(waiter);
		});
	}

	release(): void {
		const next = this.#nextWaiter();
		if (next) next.grant();
		else this.#available++;
	}

	#nextWaiter(): SlotWaiter | undefined {
		if (this.#waiting.size === 0) {
			this.#passedOver = 0;
			return this.#priority.shift();
		}
		if (this.#priority.size > 0 && this.#passedOver < PRIORITY_RUN) {
			this.#passedOver++;
			return this.#priority.shift();
		}
		this.#passedOver = 0;
		return this.#waiting.shift();
	}
}

/**
 * The process-wide bound on sweep reads. Code run through {@link SweepLimiter.run}
 * is sweep scope: every SDK CLI call it makes (and that is not a control
 * operation) waits for the shared read slot, so the gateway never has more than
 * SWEEP_READ_CONCURRENCY sweep children alive whatever the number of origins,
 * lanes or monitors being swept.
 *
 * Lane, monitor and work-observer sweeps hold the slot only for the leaf CLI
 * call. A persona sweep unit occupies an origin mailbox a user message may be
 * waiting on, so its reads are served ahead of those, one at a time, and while
 * it holds its turn it keeps the slot between its reads rather than queueing
 * behind other sweeps. It yields at the first contested read boundary, then
 * competes under the slot's bounded priority policy at subsequent boundaries.
 * A unit that hands its turn on (control, host termination or transcript
 * pagination) gives the slot up too and continues with per-read
 * acquisition, so nothing that holds the slot ever waits for a turn: there is
 * no cycle to deadlock on. Control operations (send, bind, resume, relay
 * attach) leave the sweep scope and run as ordinary interactive work.
 */
export class SweepLimiter {
	readonly #reads = new Slot(SWEEP_READ_CONCURRENCY);

	/** Runs `work` in sweep scope. Nested calls join the enclosing scope. */
	run<T>(work: () => Promise<T>, options?: { readonly slotAcquireTimeoutMs?: number }): Promise<T> {
		const current = scope.getStore();
		if (current?.limiter === this) return work();
		return scope.run(
			{
				limiter: this,
				...(options?.slotAcquireTimeoutMs === undefined ? {} : { slotAcquireTimeoutMs: options.slotAcquireTimeoutMs }),
			},
			work,
		);
	}

	/** @internal One sweep read under the shared slot. */
	async read<T>(work: () => Promise<T>): Promise<T> {
		const store = scope.getStore();
		const turn = store?.turn;
		const acquireTimeoutMs = store?.slotAcquireTimeoutMs;
		// A read a finished unit left behind (a fire-and-forget promise) is an ordinary sweep read.
		if (turn && !turn.finished)
			return await turn.serialRead(async () => {
				if (turn.readSlotHeld && !this.#reads.waiting) return await this.#heldRead(turn, work);
				if (turn.readSlotHeld && !turn.yieldedReadSlot) {
					turn.yieldedReadSlot = true;
					turn.dropReadSlot();
				}
				// Queue before releasing after the initial yield. Otherwise every
				// ordinary waiter wins by default, bypassing PRIORITY_RUN entirely.
				const grant = this.#reads.acquire("priority", acquireTimeoutMs);
				turn.dropReadSlot();
				await grant;
				// Only a unit that holds its turn keeps the slot between reads.
				if (!turn.held) {
					try {
						return await work();
					} finally {
						this.#reads.release();
					}
				}
				turn.holdReadSlot(() => this.#reads.release());
				return await this.#heldRead(turn, work);
			});
		await this.#reads.acquire("ordinary", acquireTimeoutMs);
		try {
			return await work();
		} finally {
			this.#reads.release();
		}
	}

	async #heldRead<T>(turn: SweepTurn, work: () => Promise<T>): Promise<T> {
		try {
			return await work();
		} finally {
			// A waiter may have arrived during the child. Don't make it wait
			// through non-CLI work until the unit asks for its next read.
			if (!turn.yieldedReadSlot && this.#reads.waiting) {
				turn.yieldedReadSlot = true;
				turn.dropReadSlot();
			}
		}
	}

	/** @internal Runs `work` as a persona sweep unit holding `turn`. */
	runTurn<T>(turn: SweepTurn, work: () => Promise<T>): Promise<T> {
		return scope.run({ limiter: this, turn }, work);
	}
}

/**
 * Serializes the start of persona sweep units across origins: a driver starts
 * the next origin's unit only when the current unit finished or handed its
 * turn on. The turn is taken outside every mailbox; it schedules units, while
 * the read slot is what bounds children.
 */
export class SweepTurns {
	readonly #slot = new Slot(1);

	/** The turn when it is free right now; undefined when another unit holds it. */
	tryTake(): SweepTurn | undefined {
		return this.#slot.tryAcquire() ? new SweepTurn(this.#slot) : undefined;
	}

	async take(): Promise<SweepTurn> {
		await this.#slot.acquire();
		return new SweepTurn(this.#slot);
	}
}

export class SweepTurn {
	readonly #slot: Slot;
	#held = true;
	#released = false;
	/** Releases the sweep read slot this unit holds between its reads. */
	#releaseReadSlot: (() => void) | undefined;
	#reads: Promise<void> = Promise.resolve();
	/** Unit reads running now (at most one: reads are serialized). */
	#activeReads = 0;
	#readCount = 0;
	#handedOn = false;
	/** @internal Whether this unit already let a waiter go first between reads. */
	yieldedReadSlot = false;

	constructor(slot: Slot) {
		this.#slot = slot;
	}

	/** True while this unit still holds the turn (not ended, not handed on). */
	get held(): boolean {
		return this.#held && !this.#released;
	}

	/** @internal True once the unit ended (or was abandoned). */
	get finished(): boolean {
		return this.#released;
	}

	/** True once the unit handed its turn on before ending (the per-pass `handed_on=` count). */
	get handedOn(): boolean {
		return this.#handedOn;
	}

	/** CLI reads this unit made (the per-pass `probes=` count). */
	get readCount(): number {
		return this.#readCount;
	}

	/** @internal True while this unit holds the sweep read slot. */
	get readSlotHeld(): boolean {
		return this.#releaseReadSlot !== undefined;
	}

	/** @internal Keeps the read slot until the unit ends, hands its turn on or lets another unit read. */
	holdReadSlot(release: () => void): void {
		this.#releaseReadSlot = release;
	}

	/** @internal Gives up the read slot this unit holds between reads. */
	dropReadSlot(): void {
		const release = this.#releaseReadSlot;
		this.#releaseReadSlot = undefined;
		release?.();
	}

	/** @internal Runs the unit's reads one at a time, fire-and-forget ones included. */
	async serialRead<T>(work: () => Promise<T>): Promise<T> {
		const previous = this.#reads;
		let done!: () => void;
		this.#reads = new Promise<void>((resolve) => {
			done = resolve;
		});
		await previous;
		this.#readCount++;
		this.#activeReads++;
		try {
			return await work();
		} finally {
			this.#activeReads--;
			// A unit that handed its turn on or ended while this read ran gives the slot up now.
			if (!this.held) this.dropReadSlot();
			done();
		}
	}

	/** Ends the unit: the turn goes to the next origin and the read slot is given up. */
	release(): void {
		if (this.#activeReads === 0) this.dropReadSlot();
		this.#handOn();
		this.#released = true;
	}

	/**
	 * Hands the turn to the next origin for the rest of this unit (a control
	 * operation, host termination). The unit keeps running in its own mailbox;
	 * its later reads take the read slot one leaf call at a time.
	 */
	handOn(): void {
		if (this.held) this.#handedOn = true;
		this.#handOn();
		// A read still running keeps the slot until it ends (then drops it).
		if (this.#activeReads === 0) this.dropReadSlot();
	}

	#handOn(): void {
		if (!this.#held || this.#released) return;
		this.#held = false;
		this.#slot.release();
	}
}

/** True inside sweep scope. */
export function inSweep(): boolean {
	return scope.getStore() !== undefined;
}

/** The limiter of the enclosing sweep scope, if any. */
export function currentSweep(): SweepLimiter | undefined {
	return scope.getStore()?.limiter;
}

/** Runs `work` outside any sweep scope (mailbox tasks and callbacks a unit merely schedules). */
export function outsideSweep<T>(work: () => T): T {
	return scope.exit(work);
}

/**
 * A long sweep step that is not a control operation (host termination waits
 * through its signal grace): it stays in sweep scope, so its CLI reads remain
 * sweep reads, but the unit hands its persona sweep turn to the next origin.
 */
export async function sweepHandOn<T>(work: () => Promise<T>): Promise<T> {
	scope.getStore()?.turn?.handOn();
	return await work();
}

/**
 * A control operation. Inside sweep scope it runs as ordinary interactive work
 * (its CLI calls do not take the sweep read slot), and the unit hands its
 * persona sweep turn to the next origin.
 */
export async function sweepControl<T>(work: () => Promise<T>): Promise<T> {
	const current = scope.getStore();
	if (!current) return await work();
	current.turn?.handOn();
	return await scope.exit(work);
}
