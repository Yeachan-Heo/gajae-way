import type { GatewayEngine } from "../config";
import type { BrokerGenerationListener, BrokerStartupWedge } from "./broker";
import type { BrokerLivenessVerdict } from "./broker-liveness";

/**
 * Common runtime broker client surface consumed by GatewayServer, boot, and daemon
 * observability. Both GlobalGjcClient (`engine: "gjc"`) and AgyClient (`engine: "agy"`)
 * implement this contract so chat routing, ledgering, monitors, memory, and ops stay
 * engine-agnostic.
 */
export interface RuntimeBrokerClient {
	readonly engine: GatewayEngine;
	/** Canonical state/agent directory anchoring SQLite broker authority and secret-redaction scope. */
	readonly agentDir: string;
	readonly generation: number;
	readonly isAvailable: boolean;
	readonly runtimeVersion: string | undefined;
	/** Back-compat alias consumed by ops/cycle reporting. */
	readonly gjcVersion: string | undefined;
	outage(now?: number): string | undefined;
	respawnChurn(now?: number): boolean;
	judgeLiveness(): Promise<BrokerLivenessVerdict>;
	onGeneration(listener: BrokerGenerationListener): () => void;
	setOnStartupWedgeAlert(listener: (wedge: BrokerStartupWedge) => void): void;
	preflight(): Promise<void>;
	refreshVersion(): Promise<string | undefined>;
	listAvailableModels(): Promise<string[]>;
	setMaxPoolSize(maxPoolSize: number | undefined): void;
	start(): Promise<void>;
	stop(): Promise<void>;
}
