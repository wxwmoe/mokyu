"""Task selection retries without losing or dispatching an uncertain claim twice."""
import json
import os
import subprocess
import time
from pathlib import Path

import psycopg


def main():
    assert os.environ["MOKYU_TEST_ALLOW_STATE_CHANGES"] == "isolated-only"
    faults = Path(os.environ["MOKYU_TEST_FAULT_DIR"])
    timeout = faults / "task-claim-pool-timeout"
    lost_reply = faults / "task-claim-lost-reply"
    command = [os.environ["MOKYU_TEST_BINARY"], "--config", os.environ["MOKYU_TEST_CONFIG"], "cli"]

    def cli(*args):
        result = subprocess.run([*command, *args], capture_output=True, text=True, timeout=20, check=True)
        return json.loads(result.stdout)

    url = Path(os.environ["MOKYU_TEST_DATABASE_FILE"]).read_text().strip()
    with psycopg.connect(url, autocommit=True) as db:
        db.execute("CREATE TABLE test_scheduler_claims (task uuid, token uuid)")
        try:
            db.execute("""CREATE FUNCTION test_count_claim() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN INSERT INTO test_scheduler_claims VALUES(NEW.id,NEW.lease_token); RETURN NEW; END $$""")
            db.execute("""CREATE TRIGGER test_count_claim AFTER UPDATE OF lease_token ON tasks FOR EACH ROW
                WHEN (NEW.state='running' AND NEW.lease_token IS DISTINCT FROM OLD.lease_token)
                EXECUTE FUNCTION test_count_claim()""")
            timeout.touch()
            lost_reply.touch()
            task = cli("maintenance", "run", "cleanup")["task_id"]
            time.sleep(2)
            cli("status", "--ready")
            assert cli("task", "show", task)["state"] == "queued"
            timeout.unlink()
            deadline = time.monotonic() + 35
            while time.monotonic() < deadline:
                state = cli("task", "show", task)["state"]
                if state == "completed":
                    break
                assert state in ("queued", "running"), state
                time.sleep(.2)
            else:
                raise AssertionError("scheduler did not finish the queued task")
            counts = db.execute("""SELECT count(c.token) FROM tasks t LEFT JOIN test_scheduler_claims c ON c.task=t.id
                WHERE t.parent_task_id=%s OR (t.id=%s AND t.detail->>'role' IS DISTINCT FROM 'parent')
                GROUP BY t.id""", (task, task)).fetchall()
            assert counts and all(n == 1 for (n,) in counts), counts
            cli("status", "--ready")
            print("PASS ready during claim timeouts; each executable task completed with one claim after its reply was lost")
        finally:
            timeout.unlink(missing_ok=True)
            lost_reply.unlink(missing_ok=True)
            db.execute("DROP TRIGGER IF EXISTS test_count_claim ON tasks")
            db.execute("DROP FUNCTION IF EXISTS test_count_claim()")
            db.execute("DROP TABLE test_scheduler_claims")


if __name__ == "__main__":
    main()
