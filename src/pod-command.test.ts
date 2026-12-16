import { expect, test } from 'bun:test';
import { existsSync, readFileSync } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { GkeSandboxes, type GkeSandboxOptions, KubernetesApi } from './index.ts';

const ID_FILE = '/var/tmp/.energy-sandbox-id';
const BOOT_LOG = '/var/tmp/.energy-boot.log';
const POD_LOOP = 'trap "exit 0" TERM; while :; do sleep 3600 & wait $!; done';

type Container = {
  command: string[];
  env?: { name: string; value?: string }[];
  volumeMounts?: { name: string; mountPath: string; subPath?: string }[];
};
type Manifest = { spec: { containers: Container[] } };

const engine = (options: Partial<GkeSandboxOptions> = {}) => {
  const sandboxes = new GkeSandboxes(new KubernetesApi('http://127.0.0.1:1', async () => 'test'), {
    namespace: 'sandboxes',
    serviceAccount: 'sandbox',
    image: 'sandbox:latest',
    ...options,
  });
  // The pod a sandbox, a woken sandbox, a pool's spare or a fork starts in.
  const manifest = (
    sandbox: { name: string; labels: Record<string, string> },
    pod: string,
    snapshot: string | undefined,
    how: { boot: boolean; forkedFrom?: string },
  ) =>
    (sandboxes as unknown as { manifest: (...args: unknown[]) => Manifest }).manifest(
      sandbox,
      pod,
      snapshot,
      how,
    ).spec.containers[0]!;
  return { manifest };
};

// What Kubernetes does to a command and to environment values: `$$` is an escaped `$`, and
// `$(NAME)` is a variable defined before it.
const expand = (value: string, defined: Record<string, string>) =>
  value.replace(/\$\$|\$\(([A-Za-z_][A-Za-z0-9_]*)\)/g, (match, name?: string) =>
    match === '$$' ? '$' : name !== undefined && name in defined ? defined[name]! : match,
  );

// Starts the container's command as Kubernetes would, with its files in `directory` and without
// the endless wait it settles into.
const start = (container: Container, directory: string) => {
  const env: Record<string, string> = {};
  for (const { name, value } of container.env ?? [])
    if (value !== undefined) env[name] = expand(value, env);
  const [shell, flag, script, ...rest] = container.command.map((part) => expand(part, env));
  const local = script!
    .replaceAll(ID_FILE, join(directory, 'id'))
    .replaceAll(BOOT_LOG, join(directory, 'boot.log'))
    .replace(POD_LOOP, 'exit 0');
  return Bun.spawnSync([shell!, flag!, local, ...rest], {
    env: { PATH: Bun.env.PATH, HOME: directory, ...env },
  });
};

const eventually = async (check: () => boolean) => {
  for (let attempt = 0; attempt < 100 && !check(); attempt++) await Bun.sleep(20);
  return check();
};

test('every pod a sandbox can wake in starts with the same command', () => {
  // A whole-pod snapshot is restored only into a container whose arguments match those it was
  // taken from, and a sandbox can wake in a pod built for a warm pool or for another sandbox.
  const { manifest } = engine({
    directCommands: { port: 7391 },
    boot: (labels) => ({ shell: 'start-service "$1"', args: [labels.team ?? 'none'] }),
  });
  const labels = { team: 'blue' };
  const first = manifest({ name: 'sandbox-1', labels }, 'pod-1', undefined, { boot: true });
  const woken = manifest({ name: 'sandbox-1', labels }, 'pod-2', 'snapshot-1', { boot: true });
  const spare = manifest({ name: 'spare-1', labels: {} }, 'spare-1', undefined, { boot: false });
  const fork = manifest({ name: 'sandbox-2', labels }, 'pod-3', 'snapshot-1', {
    boot: true,
    forkedFrom: 'sandbox-1',
  });
  for (const other of [woken, spare, fork]) expect(other.command).toEqual(first.command);
  // What differs between them is in their environment, which may differ across a restore.
  expect(first.env).not.toEqual(woken.env);
  expect(spare.env).not.toEqual(woken.env);
});

test("only a sandbox's first pod records its id, so a pod GKE started empty is found out", async () => {
  const { manifest } = engine({ memoryWatchdog: false });
  const directory = await mkdtemp(join(tmpdir(), 'pod-command-'));
  try {
    const first = manifest({ name: 'sandbox-1', labels: {} }, 'pod-1', undefined, { boot: false });
    expect(start(first, directory).exitCode).toBe(0);
    expect(readFileSync(join(directory, 'id'), 'utf8')).toBe('sandbox-1');

    // GKE could not restore the snapshot and started the woken pod from the image: it must stay
    // without the file, or it would pass for the sandbox and replace its saved files.
    await rm(join(directory, 'id'));
    const woken = manifest({ name: 'sandbox-1', labels: {} }, 'pod-2', 'snapshot-1', {
      boot: false,
    });
    expect(start(woken, directory).exitCode).toBe(0);
    expect(existsSync(join(directory, 'id'))).toBe(false);
  } finally {
    await rm(directory, { recursive: true });
  }
});

test('a boot service gets its arguments as given, and none of the pod command variables', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'pod-command-'));
  const out = join(directory, 'service');
  const { manifest } = engine({
    memoryWatchdog: false,
    boot: () => ({
      shell: `printf '%s|%s|%s' "$1" "$2" "\${GKE_SANDBOXES_BOOT-none}" > '${out}'`,
      args: ["it's", '$HOME $(PATH) $$ `id`'],
    }),
  });
  try {
    const first = manifest({ name: 'sandbox-1', labels: {} }, 'pod-1', undefined, { boot: true });
    expect(start(first, directory).exitCode).toBe(0);
    expect(await eventually(() => existsSync(out))).toBe(true);
    expect(readFileSync(out, 'utf8')).toBe("it's|$HOME $(PATH) $$ `id`|none");
  } finally {
    await rm(directory, { recursive: true });
  }
});

test('the command server and its token are mounted as files that a restored pod finds again', () => {
  // A ConfigMap or downward API volume mounted as a directory holds a dated folder that differs in
  // every pod, and the restored server's own executable lives in it, so a restore cannot find it.
  const { manifest } = engine({ directCommands: { port: 7391 } });
  const container = manifest({ name: 'sandbox-1', labels: {} }, 'pod-2', 'snapshot-1', {
    boot: false,
  });
  const mounts = (container.volumeMounts ?? []).filter(({ name }) =>
    ['command-server', 'command-token'].includes(name),
  );
  expect(mounts.map(({ mountPath }) => mountPath).sort()).toEqual([
    '/opt/gke-sandboxes/command-server-aarch64',
    '/opt/gke-sandboxes/command-server-x86_64',
    '/opt/gke-sandboxes/command-token',
  ]);
  for (const mount of mounts) expect(mount.subPath).toBeTruthy();
  // The token reaches the server only through that file, which a woken pod holds anew.
  expect((container.env ?? []).map(({ name }) => name)).not.toContain(
    'GKE_SANDBOXES_COMMAND_TOKEN',
  );
});
