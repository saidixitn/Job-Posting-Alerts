# Security Policy

## Reporting a Vulnerability

If you discover a security issue or accidentally exposed credential, please contact the repository maintainer directly rather than disclosing secrets in a public issue.

## Secret Hygiene

- Never commit `.env`, `credentials.json`, API keys, tokens, or authenticated database URIs.
- Always document configuration keys in `.env.example` or `*.example.json` using redacted placeholder values.
