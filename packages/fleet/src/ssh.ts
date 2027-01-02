import { homedir } from "node:os";
import { join } from "node:path";

/** `user@host`, `user@host:port`, or a host alias from the user's own ssh config. */
const TARGET = /^((?:[A-Za-z_][A-Za-z0-9._-]*@)?[A-Za-z0-9][A-Za-z0-9._-]*)(?::(\d{1,5}))?$/;

export function assertSshTarget(target: string): void {
	if (!TARGET.test(target)) throw new Error("the server must look like user@host or user@host:port");
}

/** ssh joins its arguments into one string for the remote shell, so each is quoted here. */
function quote(argument: string): string {
	return `'${argument.replaceAll("'", "'\\''")}'`;
}

/** Runs `command` on `target` with the user's own ssh keys and config. */
export function sshCommand(target: string, command: readonly string[]): readonly string[] {
	const { destination, port } = parseTarget(target);
	return [
		"ssh",
		// Nobody can answer a prompt here; an unknown or changed host key must already be trusted.
		"-oBatchMode=yes",
		"-oStrictHostKeyChecking=yes",
		"-oConnectTimeout=10",
		"-oServerAliveInterval=15",
		// The window polls, and a fresh handshake for every command would be slow.
		"-oControlMaster=auto",
		`-oControlPath=${join(homedir(), ".gajaeway-fleet", "%C")}`,
		"-oControlPersist=60",
		...(port ? [`-p${port}`] : []),
		destination,
		command.map(quote).join(" "),
	];
}

function parseTarget(target: string): { readonly destination: string; readonly port?: string } {
	const [, destination, port] = TARGET.exec(target) ?? [];
	if (!destination) throw new Error("the server must look like user@host or user@host:port");
	return { destination, ...(port ? { port } : {}) };
}

/** Turns an OpenSSH host-key refusal into the out-of-band check the user has to do first. */
export function hostKeyFailure(target: string, error: Error): Error | undefined {
	if (!/host key verification failed|host key is known|remote host identification has changed/i.test(error.message))
		return undefined;
	const match = TARGET.exec(target);
	const destination = match?.[1];
	const port = match?.[2];
	const connect = destination ? (port ? `ssh -p ${port} ${destination}` : `ssh ${destination}`) : `ssh ${target}`;
	return new Error(
		`${target}: the ssh host key is not trusted; connect once with \`${connect}\`, check the printed fingerprint, then retry`,
	);
}

/** kubectl on a server prepared by setup-server.sh. */
export function serverKubectl(target: string): (args: readonly string[]) => readonly string[] {
	assertSshTarget(target);
	return (args) => sshCommand(target, ["sudo", "-n", "k3s", "kubectl", ...args]);
}
