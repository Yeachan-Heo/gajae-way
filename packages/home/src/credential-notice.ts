export function uniqueCredentialProviders(providers: readonly string[]): string[] {
	return [...new Set(providers.filter((provider) => provider.length > 0))].sort();
}

/** Operator guidance when rotating OAuth rows were removed from the broker agent store. */
export function formatBrokerCredentialWarning(providers: readonly string[], agentDir: string): string | undefined {
	const unique = uniqueCredentialProviders(providers);
	if (unique.length === 0) return undefined;
	const list = unique.join(", ");
	return `broker_agent_skipped_credentials providers=${list} detail="The broker agent does not share rotating OAuth refresh tokens with other stores to avoid invalidating both when tokens rotate. Gajaeway does not yet provide an integrated broker login wrapper; to log in directly in the broker agent store, stop the broker service and run GJC_CODING_AGENT_DIR='${agentDir.replaceAll("'", "'\\''")}' gjc auth-broker login <provider>."`;
}
