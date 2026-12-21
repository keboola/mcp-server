import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / '.github' / 'scripts' / 'check-freeze-pr-fields.sh'

pytestmark = pytest.mark.skipif(
    shutil.which('bash') is None or shutil.which('perl') is None, reason='bash and perl are required'
)


def _run(body: str, author_type: str = 'User') -> subprocess.CompletedProcess:
    env = {**os.environ, 'PR_BODY': body, 'PR_AUTHOR_TYPE': author_type}
    return subprocess.run(['bash', str(SCRIPT)], env=env, capture_output=True, text=True, check=False)


@pytest.mark.parametrize(
    ('body', 'author_type', 'passes', 'message'),
    [
        ('Class: A\nSwitch: none\n', 'User', True, None),
        ('Class: A\r\nSwitch: none\r\n', 'User', True, None),
        ('Class: B\nSwitch: FREEZE_X off by default\nTests: off is today; on works\n', 'User', True, None),
        ('Class: B\nSwitch: none\nTests: off is today; on works\n', 'User', False, "Switch: none"),
        ('Class: B\nSwitch: None.\nTests: off is today; on works\n', 'User', False, "Switch: none"),
        ('Class: B\nSwitch: nonexistent_flag\nTests: off is today; on works\n', 'User', True, None),
        ('Class: B\nSwitch: FREEZE_X\n', 'User', False, 'Class B needs a line'),
        ('Class: B\nSwitch: FREEZE_X\nTests:\n', 'User', False, 'Class B needs a line'),
        ('Class: C\nSwitch: none\n', 'User', False, 'Class C is live on deploy'),
        ('Class: D\nSwitch: none\n', 'User', False, "Add a line 'Class:"),
        ('Switch: none\n', 'User', False, "Add a line 'Class:"),
        ('Class: A\n', 'User', False, "Add a line 'Switch:"),
        ('Class: A\nSwitch:\n', 'User', False, "Add a line 'Switch:"),
        ('', 'User', False, "Add a line 'Class:"),
        # Template guidance inside HTML comments does not satisfy a field.
        ('<!-- Class: A\nSwitch: none -->\n', 'User', False, "Add a line 'Class:"),
        ('Class: A\n<!-- Switch: none\n', 'User', False, "Add a line 'Switch:"),
        ('<!-- note -->\nClass: A\nSwitch: none\n', 'User', True, None),
        ('', 'Bot', True, None),
    ],
)
def test_freeze_pr_fields(body: str, author_type: str, passes: bool, message: str | None) -> None:
    result = _run(body, author_type)
    assert (result.returncode == 0) is passes, result.stdout + result.stderr
    if message is not None:
        assert message in result.stdout
