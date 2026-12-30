# Patch 101 – Central AI Agentic Desk placement

- Removed the AI Agent Desk navigation entry from officer and supervisor workspaces.
- Removed the citizen AI Agentic Desk panel from the Citizen Dashboard.
- Moved the existing AI Agentic Desk and guided citizen intake controls into the Citizen-only Central AI workspace.
- Kept the existing element IDs and `agent.js` handlers intact so multilingual chat, voice transcription, AI analysis, draft review, and explicit citizen confirmation continue to work.
- The staff Central AI workspace remains separate and does not show the citizen intake desk.
- The legacy staff operational AI Agent Desk section remains in the source but is not reachable through role navigation.
