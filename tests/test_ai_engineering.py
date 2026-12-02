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


if __name__ == "__main__":
    unittest.main()
