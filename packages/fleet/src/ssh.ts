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
	const [, destination, port] = TARGET.exec(target) ?? [];
	if (!destination) throw new Error("the server must look like user@host or user@host:port");
	return [
		"ssh",
		// Nobody can answer a prompt here; a changed host key still fails.
		"-oBatchMode=yes",
		"-oStrictHostKeyChecking=accept-new",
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

/** kubectl on a server prepared by setup-server.sh. */
export function serverKubectl(target: string): (args: readonly string[]) => readonly string[] {
	assertSshTarget(target);
	return (args) => sshCommand(target, ["sudo", "-n", "k3s", "kubectl", ...args]);
}
