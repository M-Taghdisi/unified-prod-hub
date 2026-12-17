import os
import subprocess
import tempfile
import unittest
from pathlib import Path


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, text=True,
                          capture_output=True).stdout.strip()


class MergeRuntimeBranchesTests(unittest.TestCase):
    def test_conflict_is_recorded_then_aborted_without_overwriting_main(self):
        with tempfile.TemporaryDirectory(prefix="minitz-merge-test-") as tmp:
            root = Path(tmp)
            origin = root / "origin.git"
            seed = root / "seed"
            git(root, "init", "--bare", str(origin))
            git(root, "init", "-b", "main", str(seed))
            git(seed, "config", "user.name", "MiniTZ Test")
            git(seed, "config", "user.email", "minitz-test@example.invalid")
            (seed / "config.txt").write_text("base\n", encoding="utf-8")
            git(seed, "add", "config.txt")
            git(seed, "commit", "-m", "base")
            git(seed, "remote", "add", "origin", str(origin))
            git(seed, "push", "-u", "origin", "main")

            git(seed, "switch", "-c", "runtime/conflict")
            (seed / "config.txt").write_text("runtime side\n", encoding="utf-8")
            git(seed, "commit", "-am", "runtime change")
            git(seed, "push", "-u", "origin", "runtime/conflict")

            git(seed, "switch", "main")
            (seed / "config.txt").write_text("main side\n", encoding="utf-8")
            git(seed, "commit", "-am", "main change")
            git(seed, "push", "origin", "main")
            git(root, "--git-dir", str(origin), "symbolic-ref", "HEAD", "refs/heads/main")

            clone = root / "clone"
            subprocess.run(["git", "clone", str(origin), str(clone)], check=True,
                           text=True, capture_output=True)
            git(clone, "config", "user.name", "MiniTZ Test")
            git(clone, "config", "user.email", "minitz-test@example.invalid")
            main_sha = git(clone, "rev-parse", "HEAD")
            evidence = root / "evidence"
            env = os.environ.copy()
            env["MERGE_EVIDENCE_DIR"] = str(evidence)

            result = subprocess.run(
                ["bash", str(Path(__file__).resolve().parents[1] / "ops" / "merge_runtime_branches.sh")],
                cwd=clone, env=env, text=True, capture_output=True,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("CONFLICT (content)", result.stdout + result.stderr, result.stdout + "\\n" + result.stderr)
            self.assertEqual(git(clone, "rev-parse", "HEAD"), main_sha)
            self.assertEqual((clone / "config.txt").read_text(encoding="utf-8"), "main side\n")
            self.assertEqual(git(clone, "status", "--porcelain"), "")
            self.assertFalse((clone / ".git" / "MERGE_HEAD").exists())
            records = list(evidence.glob("*.txt"))
            self.assertEqual(len(records), 1)
            report = records[0].read_text(encoding="utf-8")
            self.assertIn("[conflicted paths]", report)
            self.assertIn("config.txt", report)
            self.assertIn("merge_base=", report)
            self.assertIn("[index stages: path + blob ids only]", report)
            self.assertNotIn("runtime side", report)
            self.assertNotIn("main side", report)

    def test_merger_contains_no_force_theirs_strategy(self):
        script = (Path(__file__).resolve().parents[1] / "ops" / "merge_runtime_branches.sh").read_text(encoding="utf-8")
        self.assertNotIn("-X theirs", script)
        self.assertNotIn("checkout --theirs", script)


if __name__ == "__main__":
    unittest.main()
