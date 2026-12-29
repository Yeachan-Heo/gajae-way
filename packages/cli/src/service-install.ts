import { acquireLease, LeaseHeldError } from "@gajae-gateway/home";
import type { GjcInstallRunner } from "./gjc-install";
import { readRestartReceipt } from "./restart-stack";
import {
	type InstallServicesOptions,
	installPinnedGjcForServices,
	installServices,
	readServiceEngineConfig,
	servicePinManifest,
} from "./services";

export interface InstallServiceStackOptions extends InstallServicesOptions {
	readonly home: string;
	/** The command named in refusals, e.g. `services install` or `up`. */
	readonly caller: string;
	readonly gjcInstallRunner?: GjcInstallRunner;
	readonly log: (line: string) => void;
}

/** Installs the pinned GJC and the service definitions under the `services` and `update` leases. */
export async function installServiceStack(options: InstallServiceStackOptions): Promise<readonly string[]> {
	const { home, caller, gjcInstallRunner, log, ...services } = options;
	await using _services = await acquireLease(home, "services");
	// Check before touching the worker's lease: even brief contention aborts it.
	const restart = await readRestartReceipt(home);
	if (restart?.state === "queued") throw new Error(`${caller} refused while restart-stack ${restart.id} is queued`);
	const lease = await acquireLease(home, "update").catch((error: unknown) => {
		if (error instanceof LeaseHeldError)
			throw new Error(`${caller} refused while the update lease is held: ${error.message}`, { cause: error });
		throw error;
	});
	try {
		if ((await readServiceEngineConfig(home)).engine === "agy") {
			log("configured engine is agy; skipping pinned gjc install");
		} else {
			const version = await installPinnedGjcForServices({
				home,
				manifestPath: servicePinManifest(services.binDir),
				...(gjcInstallRunner === undefined ? {} : { runner: gjcInstallRunner }),
			});
			log(`installed pinned gjc ${version}`);
		}
		return await installServices(services);
	} finally {
		await lease.release();
	}
}
