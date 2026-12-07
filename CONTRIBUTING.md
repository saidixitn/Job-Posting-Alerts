# Contributing

1. Branch from `main` (`git checkout -b feat/your-change`).
2. Keep `.env`, Telegram bot tokens, and MongoDB URIs out of git.
3. Verify Python compilation before opening a pull request:
   ```bash
   python3 -m compileall -q .
   ```
