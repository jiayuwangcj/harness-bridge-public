#!/usr/bin/env python3
"""Build a public-only runtime context with pinned official Feishu CLI assets.

No credentials, host configuration or state are copied. Docker build/publish is
separate so operators can move this directory to an offline build host.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--arch', choices=['amd64', 'arm64'], default='amd64')
    args = parser.parse_args()
    repo = Path(__file__).resolve().parent.parent
    output = repo / '.runtime'
    output.mkdir(mode=0o700, exist_ok=True)
    context = Path(tempfile.mkdtemp(prefix='runtime-context-', dir=output))
    env = {**os.environ, 'CGO_ENABLED': '0', 'GOOS': 'linux', 'GOARCH': args.arch}
    for name in ['hb', 'hb-lark', 'hb-migrate']:
        subprocess.run(['go', 'build', '-trimpath', '-o', str(context / name), './cmd/' + name],
                       cwd=repo, env=env, stdin=subprocess.DEVNULL, check=True)
    for name in ['package.json', 'package-lock.json', 'tsconfig.json']:
        shutil.copyfile(repo / name, context / name)
    shutil.copyfile(repo / 'deploy/runtime/Dockerfile', context / 'Dockerfile')
    shutil.copytree(repo / 'src', context / 'src')
    module = json.loads(subprocess.check_output(
        ['go', 'mod', 'download', '-json', 'github.com/larksuite/cli@v1.0.99'],
        cwd=repo, stdin=subprocess.DEVNULL))
    assert module['Version'] == 'v1.0.99'
    source = Path(module['Dir'])
    assets = context / 'feishu-cli'
    assets.mkdir()
    for tree in ['skills', 'affordance']:
        shutil.copytree(source / tree, assets / tree)
    shutil.copyfile(source / 'LICENSE', assets / 'LICENSE')
    (assets / 'source.json').write_text(json.dumps({k: module[k] for k in ['Path', 'Version', 'Sum', 'GoModSum', 'Origin']}) + '\n')
    # Module cache / operator umask may make public assets mode 0600. These
    # assets are copied data, contain no credentials and must be readable by
    # the image's unprivileged UID, irrespective of the staging host's umask.
    for item in assets.rglob('*'):
        item.chmod(0o755 if item.is_dir() else 0o644)
    digest = hashlib.sha256()
    for file in sorted(context.rglob('*')):
        if file.is_file():
            digest.update(str(file.relative_to(context)).encode() + b'\0')
            digest.update(file.read_bytes())
    fingerprint = digest.hexdigest()
    final = output / ('runtime-context-' + fingerprint[:12])
    if final.exists():
        shutil.rmtree(context)
    else:
        context.rename(final)
    record = dict(image='harness-bridge:dev-' + fingerprint[:12],
                  context=str(final), source_fingerprint=fingerprint,
                  architecture=args.arch, cli_version='v1.0.99', channel_version='v0.1.0',
                  mcp_sdk_version='v1.8.0', delegation_protocol='hb.delegate.v1',
                  bot_management_protocol='hb.bot-management.v1',
                  conversation_card_protocol='hb.conversation-card.v1',
                  agent_protocol='hb.agent.v1', codex_cli_version='0.167.0',
                  claude_code_version='2.1.237', claude_agent_sdk_version='0.3.237',
                  claude_worker_protocol='hb.claude-code.stdio.v1',
                  claude_code_node_version='2.1.112', claude_agent_sdk_node_version='0.2.112')
    path = output / 'runtime-image-next.json'
    path.write_text(json.dumps(record) + '\n'); path.chmod(0o600)
    print(json.dumps(record))

if __name__ == '__main__':
    main()
