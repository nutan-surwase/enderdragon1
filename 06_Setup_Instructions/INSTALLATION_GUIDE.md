# Setup Instructions — CivicResolve

## Requirements
- Python 3.10+ (recommended by the supplied project README).
- A modern browser.
- Internet access for optional external services such as configured AI/email providers.

## Backend
From `01_Source_Code/Backend`:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
uvicorn main:app --reload
```

API documentation: http://127.0.0.1:8000/docs

## Frontend
Open a second PowerShell terminal. From `01_Source_Code/Frontend`:

```powershell
python -m http.server 5500
```

Open http://127.0.0.1:5500

## Environment configuration
Review `01_Source_Code/Backend/.env.example`. Create a local `.env` file in the backend directory and set only the values needed for the services you enable. Never commit real API keys, passwords, tokens, or other secrets.

## Notes
- The source README lists demo login credentials. Treat them as demo-only and change them before any shared deployment.
- Some integrations require valid provider credentials and network access.
- The original README and all patch notes are retained in `02_Documentation/Patch_History`.
- These instructions were compiled from the included README and requirements files; no live deployment was performed during packaging.


### Staff Quick Demo Login
For a controlled local demonstration, set the environment variable before starting the backend. In PowerShell, run `$env:CIVICRESOLVE_DEMO_LOGIN_ENABLED="1"` in the same terminal, then start Uvicorn. The role-aware Quick Demo button opens the Citizen Demo Portal, Department Officer Portal, or Supervisor Portal according to the selected role. The officer demo workspace is scoped to the selected department. Keep this setting disabled in production. The personal supervisor login email/password settings are not used by the demo login flow.
