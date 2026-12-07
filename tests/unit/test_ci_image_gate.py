"""Execute CI's actual verification shell with a fake Docker CLI; no daemon."""
import os
from pathlib import Path
import subprocess

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.parametrize('mode,revision,success', [
    ('missing', 'head-sha', False),
    ('inaccessible', 'head-sha', False),
    ('valid', 'old-sha', False),
    ('valid', '', False),
    ('valid', 'head-sha', True),
])
def test_pr_image_gate(tmp_path, mode, revision, success):
    workflow = yaml.safe_load((ROOT / '.github/workflows/CI.yml').read_text())
    job = workflow['jobs']['test_pr']
    assert job['permissions'] == {'contents': 'read', 'packages': 'read'}
    assert job['runs-on'] == ['self-hosted', 'falcon']
    assert 'head.repo.full_name == github.repository' in job['if']
    step = next(s for s in job['steps'] if s['name'] == 'Pull and verify PR image')
    assert step['env']['HEAD_SHA'] == '${{ github.event.pull_request.head.sha }}'
    docker = tmp_path / 'docker'
    docker.write_text("""#!/bin/bash
echo "$*" >> "$CALLS"
case "$1" in
  pull) [ "$MODE" = valid ];;
  inspect) printf '%s\\n' "$REVISION";;
  *) exit 99;;
esac
""")
    docker.chmod(0o755)
    calls = tmp_path / 'calls'
    env = dict(os.environ, PATH=str(tmp_path) + ':' + os.environ['PATH'],
               MODE=mode, REVISION=revision, CALLS=str(calls),
               PR_NUMBER='49', HEAD_SHA='head-sha')
    result = subprocess.run(['bash', '-c', step['run']], env=env, capture_output=True, text=True)
    assert (result.returncode == 0) is success, result.stdout + result.stderr
    assert calls.read_text().splitlines()[0] == 'pull ghcr.io/svtechnmaa/redfish-exporter:pr-49'
    if mode != 'valid':
        assert len(calls.read_text().splitlines()) == 1
