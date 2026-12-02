import unittest
import subprocess
import tempfile
from pathlib import Path
from swiggy_palace import ai_engineering


class EngineeringConfigTests(unittest.TestCase):
    def test_deployment_is_manual(self):
        status = ai_engineering.configuration_status()
        self.assertEqual(status["development_mode"], "automatic")
        self.assertEqual(status["groq_review"], "every_change")
        self.assertEqual(status["deployment"], "manual_explicit_approval")

    def test_secret_redaction(self):
        value = ai_engineering._sanitize("GEMINI_API_KEY=abc123secret Bearer abcdefghijklmnop", 500)
        self.assertNotIn("abc123secret", value)
        self.assertNotIn("abcdefghijklmnop", value)

    def test_review_json_is_strict(self):
        parsed = ai_engineering._json_object('{"approved": true, "findings": [], "required_changes": []}')
        self.assertIs(parsed["approved"], True)
        with self.assertRaises(ValueError):
            ai_engineering._json_object("not json")

    def test_protected_patch_paths(self):
        from swiggy_palace.ai_engineering_runner import validate_patch_paths, EngineeringRunError
        patch = "diff --git a/app.py b/app.py\n--- a/app.py\n+++ b/app.py\n"
        self.assertEqual(validate_patch_paths(patch), ["app.py"])
        protected = "diff --git a/render.yaml b/render.yaml\n--- a/render.yaml\n+++ b/render.yaml\n"
        with self.assertRaises(EngineeringRunError):
            validate_patch_paths(protected)

    def test_path_traversal_rejected(self):
        from swiggy_palace.ai_engineering_runner import validate_patch_paths, EngineeringRunError
        patch = "diff --git a/../secrets.txt b/../secrets.txt\n"
        with self.assertRaises(EngineeringRunError):
            validate_patch_paths(patch)

    def test_groq_review_fails_closed_on_findings(self):
        from swiggy_palace.ai_engineering_runner import _groq_review_json
        approved, _ = _groq_review_json('{"approved": true, "findings": ["bug"], "required_changes": []}')
        self.assertFalse(approved)

    def test_patch_apply_and_reverse_rollback(self):
        from swiggy_palace.ai_engineering_runner import _apply_patch
        with tempfile.TemporaryDirectory() as temp:
            repo = Path(temp)
            subprocess.run(["git", "init"], cwd=repo, check=True, capture_output=True)
            subprocess.run(["git", "checkout", "-b", "feature/test"], cwd=repo, check=True, capture_output=True)
            subprocess.run(["git", "config", "user.email", "test@example.invalid"], cwd=repo, check=True)
            subprocess.run(["git", "config", "user.name", "Test"], cwd=repo, check=True)
            (repo / "sample.txt").write_text("old\\n", encoding="utf-8")
            subprocess.run(["git", "add", "sample.txt"], cwd=repo, check=True)
            subprocess.run(["git", "commit", "-m", "fixture"], cwd=repo, check=True, capture_output=True)
            patch = """diff --git a/sample.txt b/sample.txt
--- a/sample.txt
+++ b/sample.txt
@@ -1 +1 @@
-old
+new
"""
            _apply_patch(repo, patch)
            self.assertEqual((repo / "sample.txt").read_text(encoding="utf-8"), "new\\n")
            _apply_patch(repo, patch, reverse=True)
            self.assertEqual((repo / "sample.txt").read_text(encoding="utf-8"), "old\\n")


if __name__ == "__main__":
    unittest.main()
