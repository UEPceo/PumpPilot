# Security checklist
- Never collect/store seed phrases or raw private keys.
- Wallet connection uses wallet-provider signing; app never has unilateral custody.
- Do not put secret RPC credentials in client-side `NEXT_PUBLIC_*` variables. Server-side secrets must be environment-managed and excluded from git.
- Treat token metadata, URLs, names and symbols as untrusted input; never render unsanitized HTML.
- Use a separate testing wallet, minimal balance, and revoke permissions when done.
- Enforce spend cap, per-position cap, daily loss cap, slippage cap, max concurrent positions, stale-feed guard, token rejection rules, and kill switch in server-side code.
- No live trade until independent review, security tests, and wallet transaction simulation are complete.
- Log decisions but redact wallet-sensitive and provider-secret data.
