# Contributing to ai-quota-queue

기여를 환영합니다! / Contributions are welcome.

## Rules / 규칙

- **Zero dependencies.** `ai_quota_queue.py` must stay a single file that runs on Python 3.9+ standard library only.
- **Local only.** No network calls, no telemetry, no accounts, no API keys.
- **Tests first.** Run the full suite before opening a PR:

  ```bash
  python3 -m unittest discover -s tests -v
  ```

  Add or update tests in `tests/test_queue.py` for any behaviour change. All 75 existing tests must keep passing.
- **Defaults are illustrative.** If you touch `providers.example.json`, keep it clearly marked as example values, not official provider limits.
- **Docs stay bilingual.** Update both the Korean and English parts of `README.md` when you change CLI flags or behaviour.
- **No personal data.** Do not include names, phone numbers, emails, home paths, API keys or other private data in issues, examples, commits or tests.

## Flow

1. Fork and branch (`git checkout -b fix/short-description`).
2. Make the change and run the tests.
3. Open a PR describing **what** changed and **why**, with a sample `--json` output if the CLI output changed.
