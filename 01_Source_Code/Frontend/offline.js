
/* CivicResolve Patch 98 — offline-first citizen submission queue.
   Complaint records are stored locally in IndexedDB; authentication tokens are never persisted there. */
(() => {
  "use strict";
  const DB_NAME = "civicresolve_offline";
  const DB_VERSION = 1;
  const STORE = "pending_complaints";
  const API_BASE = (location.hostname === "localhost" || location.hostname === "127.0.0.1")
    ? "http://127.0.0.1:8000/api"
    : "https://civicresolve-u7ba.onrender.com/api";
  let dbPromise;

  function openDB() {
    if (dbPromise) return dbPromise;
    dbPromise = new Promise((resolve, reject) => {
      if (!("indexedDB" in window)) return reject(new Error("IndexedDB is not supported in this browser."));
      const req = indexedDB.open(DB_NAME, DB_VERSION);
      req.onupgradeneeded = () => {
        const db = req.result;
        if (!db.objectStoreNames.contains(STORE)) {
          const store = db.createObjectStore(STORE, { keyPath: "client_submission_id" });
          store.createIndex("created_at", "created_at", { unique: false });
          store.createIndex("state", "state", { unique: false });
        }
      };
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => reject(req.error || new Error("Could not open offline storage."));
      req.onblocked = () => reject(new Error("Offline storage upgrade is blocked by another CivicResolve tab."));
    });
    return dbPromise;
  }

  async function transaction(mode, work) {
    const db = await openDB();
    return new Promise((resolve, reject) => {
      const tx = db.transaction(STORE, mode);
      const store = tx.objectStore(STORE);
      let result;
      try { result = work(store); } catch (e) { reject(e); return; }
      tx.oncomplete = () => resolve(result && result.result !== undefined ? result.result : result);
      tx.onerror = () => reject(tx.error || new Error("Offline storage transaction failed."));
      tx.onabort = () => reject(tx.error || new Error("Offline storage transaction was cancelled."));
    });
  }

  async function enqueue(payload, existingId) {
    const record = {
      client_submission_id: existingId || (crypto.randomUUID ? crypto.randomUUID() : `cr-${Date.now()}-${Math.random().toString(36).slice(2)}`),
      payload: { ...payload, confirmed: payload.confirmed === true },
      created_at: new Date().toISOString(),
      state: payload.confirmed === true ? "pending" : "awaiting_confirmation",
      attempts: 0,
      last_error: ""
    };
    await transaction("readwrite", store => store.put(record));
    await updateStatus();
    return record;
  }

  async function allRecords() {
    const db = await openDB();
    return new Promise((resolve, reject) => {
      const req = db.transaction(STORE, "readonly").objectStore(STORE).getAll();
      req.onsuccess = () => resolve(req.result || []);
      req.onerror = () => reject(req.error);
    });
  }

  async function updateRecord(record) {
    await transaction("readwrite", store => store.put(record));
  }

  async function removeRecord(id) {
    await transaction("readwrite", store => store.delete(id));
  }

  function statusNode() {
    let node = document.getElementById("offlineSyncStatus");
    if (!node) {
      node = document.createElement("div");
      node.id = "offlineSyncStatus";
      node.className = "offline-sync-status";
      node.setAttribute("role", "status");
      node.setAttribute("aria-live", "polite");
      const main = document.querySelector("main") || document.body;
      main.insertBefore(node, main.firstChild);
    }
    return node;
  }

  async function updateStatus(message) {
    const node = statusNode();
    try {
      const records = await allRecords();
      const pending = records.filter(r => r.state === "pending").length;
      const drafts = records.filter(r => r.state === "awaiting_confirmation" || r.state === "draft_open" || r.state === "needs_attention").length;
      const attention = records.filter(r => r.state === "needs_attention").length;
      const online = navigator.onLine;
      node.textContent = message || (online
        ? `${pending} ready to sync · ${drafts} saved draft(s) need citizen review · ${attention} need attention`
        : `Offline · ${records.length} complaint(s)/draft(s) saved on this device`);
      node.dataset.state = online ? (pending ? "pending" : "online") : "offline";
      if (drafts) {
        const draft = records.find(r => r.state === "awaiting_confirmation" || r.state === "draft_open" || r.state === "needs_attention");
        const button = document.createElement("button"); button.type="button"; button.className="action-btn"; button.textContent="Resume saved draft";
        button.addEventListener("click", async () => { draft.state="draft_open"; await updateRecord(draft); window.dispatchEvent(new CustomEvent("civicresolve:offline-resume",{detail:{payload:draft.payload,id:draft.client_submission_id}})); await updateStatus(); });
        node.appendChild(button);
      }
    } catch (err) {
      node.textContent = "Offline storage unavailable: " + err.message;
      node.dataset.state = "error";
    }
  }

  let syncing = false;
  async function syncPending() {
    if (syncing || !navigator.onLine) return;
    const token = sessionStorage.getItem("civicresolve_token") || "";
    if (!token) { await updateStatus("Online · Sign in to sync saved complaints."); return; }
    syncing = true;
    try {
      const records = (await allRecords()).filter(r => r.state === "pending" && r.payload?.confirmed === true)
        .sort((a, b) => a.created_at.localeCompare(b.created_at));
      if (!records.length) { await updateStatus(); return; }
      await updateStatus(`Syncing ${records.length} saved complaint${records.length === 1 ? "" : "s"}…`);
      for (const record of records) {
        try {
          const response = await fetch(API_BASE + "/grievances", {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              "Authorization": `Bearer ${token}`,
              "Idempotency-Key": record.client_submission_id
            },
            body: JSON.stringify(record.payload)
          });
          const data = await response.json().catch(() => ({}));
          if (!response.ok) {
            if (response.status === 401 || response.status === 403) {
              record.last_error = "Please sign in with the citizen account that created this complaint.";
              record.attempts += 1; await updateRecord(record);
              break;
            }
            if (response.status >= 400 && response.status < 500) {
              record.state = "needs_attention";
              record.last_error = data.detail || `Server rejected this complaint (${response.status}).`;
              record.attempts += 1; await updateRecord(record);
              continue;
            }
            throw new Error(data.detail || `Server error (${response.status})`);
          }
          await removeRecord(record.client_submission_id);
          window.dispatchEvent(new CustomEvent("civicresolve:offline-synced", { detail: { id: record.client_submission_id, result: data } }));
        } catch (err) {
          record.attempts += 1;
          record.last_error = String(err.message || err);
          await updateRecord(record);
          break;
        }
      }
      const remaining = (await allRecords()).filter(r => r.state !== "synced");
      const attention = remaining.filter(r => r.state === "needs_attention").length;
      await updateStatus(attention
        ? `${remaining.length} saved complaint(s) remain; ${attention} need review.`
        : remaining.length ? `${remaining.length} complaint(s) still waiting for a connection or sign-in.`
        : "Online · All saved complaints synchronized successfully.");
    } finally { syncing = false; }
  }

  async function saveOffline(payload) {
    const record = await enqueue(payload);
    await updateStatus(`Saved on this device · Reference ${record.client_submission_id.slice(0, 12)} · Will sync when online and signed in.`);
    return record;
  }

  async function clearDraft(id) { if (id) await removeRecord(id); await updateStatus(); }
  window.CivicResolveOffline = { saveOffline, syncPending, updateStatus, allRecords, clearDraft };
  window.addEventListener("online", () => { updateStatus(); setTimeout(syncPending, 800); });
  window.addEventListener("offline", () => updateStatus());
  window.addEventListener("storage", e => {
    if (e.key === "civicresolve_token" && navigator.onLine) syncPending();
  });
  document.addEventListener("visibilitychange", () => {
    if (!document.hidden && navigator.onLine) syncPending();
  });
  if ("serviceWorker" in navigator && (location.protocol === "https:" || location.hostname === "localhost")) {
    window.addEventListener("load", () => navigator.serviceWorker.register("./service-worker.js").catch(err => {
      console.warn("CivicResolve service worker registration failed:", err);
    }));
  }
  updateStatus();
  if (navigator.onLine) setTimeout(syncPending, 1500);
})();
