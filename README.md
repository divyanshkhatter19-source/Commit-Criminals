# Commit Criminals

Commit Criminals checks GitHub issues and pull requests against the repository they're filed on. Paste a link and it splits the report into separate claims, downloads a read-only snapshot of the repository, and looks for each claim in the source, tests, docs and commit history. Every claim comes back with a verdict, a confidence score and the evidence behind it, including contradictions such as a cited file that doesn't exist or a line number past the end of the file.

Live site: https://commit-criminals.vercel.app

Built by team Caffeine Overflow (Divyansh Khatter, Niharika Singh, Sehajpreet Singh, Raghav Agarwal) for Hacktoberfest Hack Day, Sonipat, problem statement PS02. See [HACKATHON.md](HACKATHON.md).

## What it does with a report

1. **Splits it into claims.** Code blocks, issue-template comments, tables and headings are stripped; the rest is broken into statements that can be checked on their own (file paths, versions, expected and observed results are pulled out).
2. **Takes a snapshot.** The default branch is downloaded from `codeload.github.com` (capped at 60 MB, regular files only, extracted with path checks). Recent commits and release tags come from the GitHub API when it's available. For pull requests, the changed files and patches are read too.
3. **Collects evidence.** For every claim it checks whether cited files and line numbers exist, searches source and docs for the identifiers the claim mentions, finds related tests and commits and, for PRs, whether the diff touches what the description says it does.
4. **Scores it.** Matches on exact files and identifiers weigh more than matches on common words, only the six strongest supporting items count, and contradicting evidence is applied last so it can't be outvoted. The aggregation runs as a Bend kernel when a Bend runtime is configured, with an equivalent Python fallback otherwise.
5. **Reports.** You get a per-claim verdict, an overall status, missing evidence, the limits of the check, suggested labels and a Markdown report, and you can ask follow-up questions that are answered only from the stored evidence.

It never posts to GitHub, never closes or labels anything, and never guesses whether a report was written by a person or a model.

## Run it locally

```bash
pip install -r requirements.txt
python triage_backend_ONE_FILE.py
```

Open http://127.0.0.1:8080 for the web UI and http://127.0.0.1:8080/docs for the API reference. No keys are needed. Unauthenticated GitHub API calls are limited to 60 an hour; set `GITHUB_TOKEN` (a token with no scopes is enough for public repositories) to raise that.

## Deployment (Vercel)

`index.html` is served as a static page and `api/index.py` runs the FastAPI backend as a Python function; `vercel.json` routes `/api/*`, `/health`, `/ready`, `/docs`, `/openapi.json`, `/metrics` and `/webhooks/*` to it. On Vercel the backend switches itself to serverless mode: SQLite and snapshots live in `/tmp`, and analyses run inside the request (`SYNC_ANALYSES`), because background tasks are frozen once a response is sent.

Recommended environment variables in the Vercel project:

| Variable | Why |
| --- | --- |
| `GITHUB_TOKEN` | Raises the GitHub API limit from 60 to 5,000 requests an hour. Without it, links to issues stop resolving once the shared limit is used up (pasting the report text still works). |
| `CORS_ORIGINS` | Set to `https://commit-criminals.vercel.app` so other sites can't call the API from a browser. |
| `LLM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL` | Optional. Any OpenAI-compatible endpoint; used for claim extraction and summaries. Without it the heuristic pipeline runs. |
| `ADMIN_API_TOKEN` | Optional. If set, starting analyses and leaving feedback require `Authorization: Bearer <token>`, which also locks out the public web UI. |

State is per function instance: the stored analysis list and the SSE progress stream only see analyses run on the same instance. The web UI doesn't depend on either; it gets the full result from one request and sends it back when you ask a question.

## API

| Endpoint | Purpose |
| --- | --- |
| `POST /api/v1/triage` | Run a full check now and return the result: `{"url": "https://github.com/o/r/issues/1"}` or `{"repository": "o/r", "title": "…", "body": "…"}` |
| `POST /api/v1/analyses` | Queue a check (`202`); `?wait=true` runs it inline |
| `GET /api/v1/analyses/{id}/bundle` | Everything about one analysis: claims, evidence, trace, report |
| `GET /api/v1/analyses/{id}/events` | Server-sent progress events (long-running hosts only) |
| `GET /api/v1/analyses/{id}/claims`, `/report`, `/trace` | Individual parts |
| `GET /api/v1/claims/{claim_id}/evidence` | Evidence for one claim |
| `POST /api/v1/analyses/{id}/feedback` | Record agreement or disagreement; never applied automatically |
| `POST /api/v1/assistant/chat` | Questions answered from the stored evidence |
| `POST /webhooks/github` | GitHub App ingestion, HMAC-verified when `GITHUB_WEBHOOK_SECRET` is set |
| `GET /health`, `/ready`, `/metrics`, `/api/v1/meta` | Operations |

## Security notes

- Report text is treated as data. Prompt-injection patterns are detected and flagged, untrusted text is wrapped before it reaches a model, and reproduction commands are planned but never executed.
- Outbound requests go only to `api.github.com` and `codeload.github.com`; repository names are validated before any request, so input can't redirect a fetch (no SSRF).
- Archives are size-capped while streaming; only regular files under 512 KB are extracted, symlinks and paths that escape the snapshot directory are skipped.
- New analyses are rate-limited per client (`ANALYSIS_RATE_PER_MINUTE`, default 8) on top of the general limit; request bodies are capped at 1 MB.
- Secrets come only from environment variables and are scrubbed from logs.

## Files

- `triage_backend_ONE_FILE.py`: the whole backend (agents, workflow, GitHub snapshotting, API).
- `index.html`: the web UI, including the three.js evidence table.
- `api/index.py`, `vercel.json`, `requirements.txt`: Vercel deployment.
- `AGENTS.md`: notes for coding agents working on the repo.

Licensed under Apache-2.0.
