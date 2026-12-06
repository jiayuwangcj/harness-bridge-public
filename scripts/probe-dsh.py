#!/usr/bin/env python3
"""Opt-in paid native DSH probe. No chat messages; credentials stay in files.

Build Go and TypeScript first. This probe makes one short real model request,
then checks HTTP idempotency and restart/delivery recovery without more inference.
"""
import argparse
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request


def run(args, root):
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
    base = f'http://127.0.0.1:{port}'
    token = secrets.token_urlsafe(36)
    origin = dict(frontend='probe-frontend', platform='probe', app='probe-app',
                  tenant='probe-tenant', kind='p2p', chat='probe-chat', actor='probe-user')
    target = dict(node='probe-node', provider='probe-dsh', capability='agent.dsh.turn.v1')
    config = dict(version='hb.config.v1', mode='direct', listen=f'127.0.0.1:{port}',
                  state_dir=str(root / 'state'),
                  credentials=[dict(id=origin['frontend'], role='frontend', token=token)],
                  grants=[dict(subject=origin['frontend'], origin=origin, target=target,
                               workspace='probe-workspace', session='probe-session')],
                  node=dict(id=target['node'], slots=1,
                            workspaces=[dict(id='probe-workspace', path=str(root), resource='probe-worktree')],
                            providers=[dict(kind='dsh', options=dict(
                                id=target['provider'], worker=str(Path(args.worker).resolve()),
                                state_dir=str(root / 'native'), key_file=str(Path(args.key_file).resolve()),
                                model=dict(provider='deepseek-official', model='deepseek-flash', reasoningEffort='off'),
                                max_tokens=256, timeout_seconds=90))]))
    path = root / 'config.json'
    path.write_text(json.dumps(config))
    path.chmod(0o600)

    def call(method, route, payload=None):
        request = urllib.request.Request(base + route, method=method,
                  data=None if payload is None else json.dumps(payload).encode(),
                  headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'})
        with urllib.request.urlopen(request, timeout=5) as response:
            data = response.read()
            return json.loads(data) if data else None

    def start():
        process = subprocess.Popen([str(Path(args.binary).resolve()), '-config', str(path)],
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                   stderr=subprocess.DEVNULL)
        for _ in range(100):
            if process.poll() is not None:
                raise RuntimeError('probe process failed to start')
            try:
                call('GET', '/healthz')
                return process
            except (OSError, urllib.error.URLError):
                time.sleep(.05)
        process.terminate()
        process.wait(timeout=7)
        raise RuntimeError('probe startup timeout')

    def stop(process):
        process.terminate()
        try:
            process.wait(timeout=7)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()

    def requests():
        return sum(1 for file in (root / 'native').rglob('*.jsonl')
                   for line in file.read_text().splitlines()
                   if json.loads(line).get('type') == 'request/header')

    process = start()
    try:
        request = dict(version='hb.v1', request_id='probe-input', origin=origin,
                       target=target, workspace='probe-workspace', session='probe-session',
                       input=dict(text='Reply with exactly HB_DSH_OK. Do not use tools.'))
        deadline = time.monotonic() + 95
        while True:
            try:
                task = call('POST', '/v1/tasks', request)
                break
            except urllib.error.HTTPError as error:
                if error.code != 404 or time.monotonic() > deadline:
                    raise RuntimeError('probe task not admitted') from None
                time.sleep(.05)
        duplicate = call('POST', '/v1/tasks', request)
        assert duplicate['id'] == task['id'], 'idempotency failed'
        while time.monotonic() < deadline:
            task = call('GET', '/v1/tasks/' + task['id'])
            if task['state'] in ('succeeded', 'failed', 'cancelled', 'unknown'):
                break
            time.sleep(.1)
        assert task['state'] == 'succeeded', 'native request did not succeed'
        result = task['result']
        assert result['output']['text'].strip() == 'HB_DSH_OK', 'unexpected probe output'
        assert result['model'] == 'deepseek-official/deepseek-flash', 'incorrect model'
        assert result['usage']['inputTokens'] > 0 and result['usage']['outputTokens'] > 0
        events = call('GET', '/v1/tasks/' + task['id'] + '/events')
        assert any(e['state'] == 'running' and e.get('result', {}).get('model') == result['model']
                   for e in events), 'missing native model observation while running'
        pending = call('GET', '/v1/deliveries')
        assert len(pending) == 1, 'missing durable delivery'
        before = requests()
        assert before == 1, 'probe unexpectedly repeated inference'
        stop(process)
        process = start()
        assert call('GET', '/v1/tasks/' + task['id'])['state'] == 'succeeded'
        assert call('GET', '/v1/deliveries')[0]['id'] == pending[0]['id']
        time.sleep(.2)
        assert requests() == before, 'restart replayed model execution'
        call('POST', '/v1/deliveries/' + pending[0]['id'] + '/ack', {})
        assert call('GET', '/v1/deliveries') == [], 'delivery ack not persisted'
        evidence = dict(state='succeeded', model=result['model'], usage=result['usage'],
                        native_requests=before, idempotency=True, running_model=True,
                        restart_without_inference=True, durable_delivery=True)
        output = root / 'evidence.json'
        output.write_text(json.dumps(evidence))
        output.chmod(0o600)
        print(json.dumps(evidence))
    finally:
        stop(process)


if __name__ == '__main__':
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', required=True)
    parser.add_argument('--worker', default='dist/src/dsh-worker.js')
    parser.add_argument('--key-file', default=str(Path.home() / '.config/harness-bridge/deepseek-api-key'))
    parser.add_argument('--evidence-dir', help='new private directory; keeps native logs and probe state')
    args = parser.parse_args()
    if args.evidence_dir:
        root = Path(args.evidence_dir).resolve()
        root.mkdir(mode=0o700, parents=True, exist_ok=False)
        run(args, root)
    else:
        with tempfile.TemporaryDirectory(prefix='hb-go-dsh-probe-') as directory:
            run(args, Path(directory))
