"""One command for the whole trial: check the four servers, build, copy the program, smoke-test, run, collect.
Safe to start again: finished runs in completed.jsonl are skipped. Uses only the Python standard library."""
import concurrent.futures as cf, ctypes, hashlib, json, os, random, shlex, subprocess, sys, tarfile, time, traceback
from pathlib import Path
root = Path(__file__).resolve().parent; TEST = os.environ.get('V1T_TEST') == '1'
cfg = root.parent / 'cloud-20261205-042456/ssh.conf'; NAME = 'cloud-v1-531'
REMOTE = ('/tmp/v2t_remote/' if TEST else '/root/') + NAME; BINARY = REMOTE + '/build/hotbucket_v1_gate'
ROLES = ['a', 'b', 'c']; IPS = dict(a='192.0.2.236', b='192.0.2.239', c='192.0.2.241'); COORD = '192.0.2.242'; PORT = 18120; N = 16
RULE = f'INPUT -p tcp --dport {PORT}:{PORT + N - 1} ! -s {COORD}/32 -m comment --comment {NAME} -j DROP'
log_file = (root / 'run.log').open('a', encoding='utf-8')
def say(*x):
    s = time.strftime('%H:%M:%S ') + ' '.join(map(str, x)); print(s, flush=True); log_file.write(s + '\n'); log_file.flush()
def ssh(role, command, **kw):
    return subprocess.run(['ssh', '-T', '-F', str(cfg), '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', '-o', 'ConnectionAttempts=3', '-o', 'ServerAliveInterval=15', 'fyp-' + role, command], **kw)
def out(role, command):
    r = ssh(role, command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT); t = r.stdout.decode(errors='replace')
    if r.returncode: raise RuntimeError(f'{role}: {command[:160]}\n{t[-3000:]}')
    return t
class Shell:
    def __init__(self, role):
        self.role = role
        self.proc = subprocess.Popen(['ssh', '-T', '-F', str(cfg), '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=15', '-o', 'ConnectionAttempts=3', '-o', 'ServerAliveInterval=15', '-o', 'ServerAliveCountMax=8', 'fyp-' + role, 'bash -s'],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=(root / f'{role}-ssh.log').open('ab'))
    def call(self, command):
        mark = '__V1T_STATUS__'; self.proc.stdin.write((command + f'\nprintf "\\n{mark}%d\\n" "$?"\n').encode()); self.proc.stdin.flush(); lines = []
        for raw in self.proc.stdout:
            line = raw.decode(errors='replace').rstrip()
            if line.startswith(mark):
                if int(line[len(mark):]): raise RuntimeError(f'{self.role}: {command[:200]}\n' + '\n'.join(lines[-30:]))
                return '\n'.join(lines)
            lines.append(line)
        raise ConnectionError(f'{self.role}: SSH connection ended')
    def close(self):
        try: self.proc.stdin.close(); self.proc.wait(timeout=20)
        except Exception: self.proc.kill()
def place(service, shift): return ROLES[(service + shift) % 3]
def start(shell, shift, wait, label):
    mine = [n for n in range(N) if place(n, shift) == shell.role]; d = f'{REMOTE}/logs/{label}'; parts = [f'mkdir -p {d}', 'pids=""']
    for n in mine:
        cmd = f'{BINARY} server --port {PORT + n} --node-id {n} --nodes {N} --buckets 288 --bind-ip {IPS[shell.role]}'
        if TEST: cmd = "bash -c 'echo kv_server_ready; exec sleep 3000'"
        parts.append(f'{{ HOTBUCKET_QUIET=1 HOTBUCKET_CQ_WAIT={wait} {cmd} > {d}/service-{n}.log 2>&1 & pids="$pids $!"; }}')
    ready = ' '.join(f'{d}/service-{n}.log' for n in mine)
    parts.append(f'ok=0; for t in $(seq 150); do if [ "$(grep -l kv_server_ready {ready} 2>/dev/null | wc -l)" = {len(mine)} ]; then ok=1; break; fi; sleep .1; done; [ $ok = 1 ] || {{ tail -n 5 {ready}; false; }}')
    shell.call(' && '.join(parts[:2]) + ' && ' + '; '.join(parts[2:-1]) + '; ' + parts[-1])
def stop(shell): shell.call('kill $pids 2>/dev/null; wait $pids 2>/dev/null; pids=""; true')
def one(shells, pool, row):
    label, shift = row['label'], row['block'] % 3; d = f'{REMOTE}/results/{label}'
    ends = ' '.join(f'--endpoint {IPS[place(n, shift)]}:{PORT + n}' for n in range(N))
    cmd = f'{BINARY} run --transport {"local" if TEST else "rdma"} --input {REMOTE}/inputs/{row["file"]} --models {REMOTE}/inputs --out {d} --buckets 288 --value-bytes {row["value_bytes"]} --machines 3 {ends}'
    try:
        list(pool.map(lambda r: start(shells[r], shift, row['wait'], label), ROLES)); began = time.time()
        shells['coord'].call(f'if [ -d {d} ]; then mv {d} {d}.prior-$(date +%s); fi; mkdir -p {d} && HOTBUCKET_CQ_WAIT={row["wait"]} timeout 1500 {cmd} > {d}/stdout.log 2> {d}/stderr.log || {{ tail -n 5 {d}/stdout.log {d}/stderr.log; false; }}')
        text = shells['coord'].call(f'cat {d}/stdout.log')
        if 'run_complete=1' not in text or 'failures=0' not in text: raise RuntimeError(text[-500:])
        seconds = time.time() - began
        archive = root / 'results' / (label + '.tgz'); part = archive.with_suffix('.part')
        with part.open('wb') as f: subprocess.run(['ssh', '-T', '-F', str(cfg), 'fyp-coord', f'tar -C {REMOTE}/results -czf - {label}'], stdout=f, check=True, timeout=600)
        with tarfile.open(part) as t: names = t.getnames()
        assert any(x.endswith('windows.csv') for x in names); os.replace(part, archive)
        return dict(row, seconds=round(seconds, 1), sha256=hashlib.sha256(archive.read_bytes()).hexdigest(), finished=time.strftime('%F %T'))
    finally:
        for r in ROLES:
            try: stop(shells[r])
            except Exception as e: say('stop problem', r, str(e)[:120])
def order():
    runs = json.loads((root / 'runs.json').read_text()); r = random.Random(20261226531); todo = []
    for phase, wait, block in [('large','sleep',b) for b in range(3)]:
        rows = [dict(x, label=x['file'][:-4]) for x in runs if (x['phase'], x['wait'], x['block']) == (phase, wait, block)]; r.shuffle(rows); todo.extend(rows)
    assert len(todo) == len(runs); return todo
def main():
    if os.name == 'nt': ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)   # keep Windows awake until this program ends
    (root / 'results').mkdir(exist_ok=True)
    for line in (root / 'FROZEN_SHA256.txt').read_text().splitlines():
        h, f = line.split('  ', 1); assert hashlib.sha256((root / f).read_bytes()).hexdigest() == h, 'changed file: ' + f
    say('== 1/5 checking the four servers ==')
    for role in ['coord'] + ROLES:
        t = out(role, 'hostname; ip -4 -o addr show scope global | awk \'{print $4}\'; rdma link; nproc; grep -m1 "model name" /proc/cpuinfo; uname -r; (command -v cmake3 || command -v cmake); g++ --version | head -1'); (root / f'{role}-ready.log').write_text(t, encoding='utf-8')
        want = COORD if role == 'coord' else IPS[role]
        if not TEST and ('state ACTIVE' not in t or want + '/' not in t): raise RuntimeError(f'{role}: RDMA link or private address is not as expected\n{t}')
        say(role, 'ok')
    say('== 2/5 upload and build (about 2 minutes) ==')
    archive = root / 'upload.tgz'; h = hashlib.sha256(archive.read_bytes()).hexdigest(); state = out('coord', f'cat {REMOTE}/built 2>/dev/null || true').strip()
    if state != h:
        with archive.open('rb') as f: ssh('coord', f'umask 077 && mkdir -p {REMOTE} && cd {REMOTE} && cat > upload.tgz && echo "{h}  upload.tgz" | sha256sum -c - && tar xzf upload.tgz', stdin=f, check=True)
        t = out('coord', f'cd {REMOTE} && C=$(command -v cmake3 || command -v cmake) && $C -S source -B build -DCMAKE_BUILD_TYPE=Release -DHOTBUCKET_ENABLE_RDMA=ON && $C --build build -j4 --target hotbucket_v1_gate hotbucket_remote_kv_tests hotbucket_write_through_tests 2>&1 && ./build/hotbucket_remote_kv_tests && ./build/hotbucket_write_through_tests')
        (root / 'build.log').write_text(t, encoding='utf-8'); out('coord', f'echo {h} > {REMOTE}/built')
    say('== 3/5 copy the program to the memory servers ==')
    binary = ssh('coord', 'cat ' + BINARY, stdout=subprocess.PIPE, check=True).stdout; bh = hashlib.sha256(binary).hexdigest(); (root / 'program.sha256').write_text(bh)
    for role in ROLES:
        if TEST: continue
        ssh(role, f'umask 077 && mkdir -p {REMOTE}/build && cat > {BINARY}.new && chmod 700 {BINARY}.new && mv {BINARY}.new {BINARY}', input=binary, check=True); assert bh in out(role, 'sha256sum ' + BINARY)
    done = {}
    if (root / 'completed.jsonl').exists(): done = {json.loads(x)['label']: 1 for x in (root / 'completed.jsonl').read_text().splitlines() if x.strip()}
    shells = {}; guarded = []
    def connect():                       # open the four management sessions and set the temporary firewall rule again
        for s in shells.values(): s.close()
        shells.clear(); guarded.clear()
        for role in ['coord'] + ROLES: shells[role] = Shell(role); shells[role].call('true')
        if not TEST: shells['coord'].call(f'pkill -f "^{BINARY} run"; true')     # a client left over from a dropped connection
        for role in ROLES:
            if TEST: continue
            shells[role].call(f'pkill -f "^{BINARY} server" ; while iptables -w -D {RULE} 2>/dev/null; do :; done; iptables -w -I {RULE}'); guarded.append(role)
    def reconnect(why):
        for n in range(1, 61):
            say(f'connection lost ({str(why)[:80]}), reconnecting, try {n}'); time.sleep(min(60, 10 * n))
            try: connect(); say('connected again'); return
            except (ConnectionError, OSError, RuntimeError) as e: why = e
        raise ConnectionError('no connection for about an hour')
    LOST = (ConnectionError, OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired)
    try:
        try: connect()
        except LOST as e: reconnect(e)
        with cf.ThreadPoolExecutor(3) as pool:
            say('== 4/5 short test =='); waits = []
            for w in ('sleep', 'event'):
                try: r = one(shells, pool, dict(label='smoke-' + w, file='smoke.bin', value_bytes=16, block=0, wait=w)); waits.append(w); say('short test', w, 'ok', r['seconds'], 's')
                except ConnectionError: raise
                except Exception as e:
                    (root / f'smoke-{w}-error.log').write_text(traceback.format_exc(), encoding='utf-8'); say('short test', w, 'FAILED:', str(e)[-600:])
                    if w == 'sleep' or done: raise
            todo = [x for x in order() if x['wait'] in waits]; say(f'== 5/5 {len(todo)} runs, {sum(x["label"] in done for x in todo)} already finished ==')
            for i, row in enumerate(todo):
                if row['label'] in done: continue
                failed = 0
                while True:
                    try: r = one(shells, pool, row); break
                    except Exception as e:
                        lost = isinstance(e, LOST); failed += not lost; say('run', row['label'], 'interrupted' if lost else f'failed ({failed})', str(e)[-300:])
                        with (root / 'failures.jsonl').open('a') as f: f.write(json.dumps(dict(label=row['label'], lost_connection=lost, error=str(e)[-1500:], time=time.strftime('%F %T'))) + '\n')
                        if lost: reconnect(e)
                        elif failed == 3: raise
                with (root / 'completed.jsonl').open('a') as f: f.write(json.dumps(r) + '\n')
                say(f'[{i + 1}/{len(todo)}]', row['label'], r['seconds'], 's')
        say('ALL DONE.')
    finally:
        for role in guarded:
            try: stop(shells[role]); shells[role].call(f'iptables -w -D {RULE}'); say(role, 'cleaned')
            except Exception as e: say('cleanup problem', role, str(e)[:200])
        for s in shells.values(): s.close()
if __name__ == '__main__':
    assert not TEST
    try: main()
    except BaseException as e:
        (root / 'run_error.log').write_text(traceback.format_exc(), encoding='utf-8'); say('STOPPED:', type(e).__name__, str(e)[-1500:]); sys.exit(1)
