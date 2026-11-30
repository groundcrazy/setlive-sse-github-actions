# SetLive SSE Worker (GitHub Actions + Supabase)

## Schedule (Myanmar time, Asia/Yangon)

- Monday-Friday: 09:25-09:31
- Monday-Friday: 11:00-12:02
- Monday-Friday: 13:55-14:01
- Monday-Friday: 15:45-16:31
- Saturday-Sunday: no connection

## GitHub repository setup

1. Put `worker.js` at the repository root.
2. Put `setlive-sse.yml` at `.github/workflows/setlive-sse.yml`.
3. Commit `package.json`. The workflow runs `npm install` to install dependencies. For reproducible builds, you can also run `npm install` locally and commit the generated `package-lock.json`.
4. In GitHub: Settings -> Secrets and variables -> Actions -> New repository secret, add:
   - `SUPABASE_URL`
   - `SUPABASE_SERVICE_ROLE_KEY`
   - `SETLIVE_API_KEY`
5. In Supabase, ensure `twod_live_stream` has a row with `id = 1`, and columns compatible with `live`, `raw_json`, `connection_status`, and `updated_at`.
6. Enable GitHub Actions for the repository. The scheduled workflow uses UTC cron times converted from Myanmar time.

## Important limitations

GitHub Actions scheduled workflows are best-effort and can start late. This matters especially for the 6-minute sessions (09:25-09:31 and 13:55-14:01), which may be partly or entirely missed if GitHub queues the run late. A continuously running VPS/container is more reliable if those short windows must be captured exactly.

GitHub-hosted jobs have a maximum runtime; this workflow sets a 70-minute timeout to cover the longest 62-minute session. Keep the `SUPABASE_SERVICE_ROLE_KEY` only in GitHub Secrets and never expose it in frontend code or logs.

The workflow's `workflow_dispatch` option is for manual testing. A manually launched run only connects if it is inside one of the configured weekday sessions; otherwise it exits.
