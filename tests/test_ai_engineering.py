import unittest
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
        patch = "diff --git a/app.py b/app.py\\n--- a/app.py\\n+++ b/app.py\\n"
        self.assertEqual(validate_patch_paths(patch), ["app.py"])
        protected = "diff --git a/render.yaml b/render.yaml\\n--- a/render.yaml\\n+++ b/render.yaml\\n"
        with self.assertRaises(EngineeringRunError):
            validate_patch_paths(protected)

    def test_path_traversal_rejected(self):
        from swiggy_palace.ai_engineering_runner import validate_patch_paths, EngineeringRunError
        patch = "diff --git a/../secrets.txt b/../secrets.txt\\n"
        with self.assertRaises(EngineeringRunError):
            validate_patch_paths(patch)


if __name__ == "__main__":
    unittest.main()
