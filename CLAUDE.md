# Job Sniper: instructions for Claude Code

## What this project is
A bot that alerts Viraj on Discord within minutes of a company posting a job on its
**official careers site**. It runs on GitHub Actions every 5 minutes (free, no server).

- `sniper.py`: polls company career APIs (Greenhouse, Lever, Ashby, Workday, Amazon) plus
  the SimplifyJobs feed as a backup, dedupes, filters, sends Discord/Telegram alerts
- `companies.yaml`: companies grouped into sections (`big_tech`, `startup`, `boston`),
  title/location filters, Boston location matching, aggregator feeds
- `.github/workflows/sniper.yml`: 5-minute cron; commits `state/seen.json` back to the repo
- `state/seen.json`: job IDs already seen (first run per source seeds silently, no spam)

Each section maps to its own Discord channel via secrets: `DISCORD_WEBHOOK_BIG_TECH`,
`DISCORD_WEBHOOK_STARTUP`, `DISCORD_WEBHOOK_BOSTON`, `DISCORD_WEBHOOK_AGGREGATOR`
(fallback: `DISCORD_WEBHOOK_DEFAULT`). Any job located in the Boston area is also
posted to the Boston channel.

## Your job: get this live, in this order

### Step 1: Test locally
```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python sniper.py --test
```
The code was written in a sandbox that could NOT reach the company APIs, so this is the
first real test. Lines with `✗` are broken sources.

### Step 2: Fix broken sources
For each `✗`:
- `ats: auto` slugs were guesses. Find the company's real careers page (web search),
  open a job posting, and read the ATS + slug from the URL
  (`job-boards.greenhouse.io/<slug>`, `jobs.ashbyhq.com/<slug>`, `jobs.lever.co/<slug>`,
  `<tenant>.wdN.myworkdayjobs.com/<site>`). Update `companies.yaml` with the explicit `ats`.
- If a company doesn't use a supported ATS (custom site), remove it and list it for Viraj.
- If a Workday or Amazon fetcher fails on response shape, inspect the real JSON with curl
  and fix the fetcher in `sniper.py`.
- Re-run `--test` until all remaining sources pass. Then run `python sniper.py --dry-run`
  and sanity-check that the filters aren't too strict or too loose (show Viraj counts per company).
- Reset `state/seen.json` to `{}` afterwards so production seeds fresh.

### Step 3: Discord webhooks (needs Viraj)
Viraj must create these himself: a Discord server with channels `#big-tech`, `#startups`,
`#boston`, `#job-boards`, and a webhook for each (Channel settings → Integrations →
Webhooks → New Webhook → Copy URL). Walk him through it and ask him to paste the URLs.
Never write webhook URLs into any file or commit; they go only into GitHub secrets.
Optionally send one test message to each webhook with curl so he can confirm his phone buzzes.

### Step 4: GitHub (confirm with Viraj before running)
`gh` is already logged in as **Viraj012**. Before creating anything, confirm the repo name
(suggest `job-sniper`) and that it will be **public** (public = unlimited free Actions
minutes; private would exceed the 2,000 free minutes/month at a 5-minute cron).
```bash
git init && git add . && git commit -m "Job Sniper"
gh repo create job-sniper --public --source=. --push
gh secret set DISCORD_WEBHOOK_BIG_TECH     # paste when prompted; repeat for each secret
gh workflow run sniper.yml
gh run watch
```
The first run seeds silently. Trigger a second run and confirm it completes with no errors.

### Step 5: Report back
Tell Viraj: which companies are live, which were removed and why, and how to add more.

## Rules
- Ask before anything public or irreversible (creating the repo, pushing, deleting files).
- Never commit secrets. Keep `.venv/` out of git.
- Keep changes minimal; don't restructure the project unless something is actually broken.
- Known limits to mention honestly: GitHub cron can drift 5-15 min; Google, Meta, Apple and
  Microsoft have no stable public job API (suggest their official job-alert emails instead).

## Adding companies later
```yaml
- { name: Figma, ats: greenhouse, slug: figma }
- { name: Nvidia, ats: workday, host: nvidia.wd5.myworkdayjobs.com, tenant: nvidia, site: NVIDIAExternalCareerSite, searches: ["software engineer"] }
```
Always run `python sniper.py --test` after editing.
