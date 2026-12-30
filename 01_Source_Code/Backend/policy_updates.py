"""Validated, versioned HackFusion live policy snapshots (V1 -> V4).

Policy test cases are retained for deterministic evaluation only and are never
loaded into the live grievance table.
"""
from __future__ import annotations
import csv, json, os, tempfile, threading
from pathlib import Path

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
VERSIONS = DATA / "policy_versions"
STATE_FILE = DATA / "active_policy.json"
LOCK = threading.RLock()
REQUIRED_FILES = ("department_directory.csv", "fields.csv", "grievance_category_master.csv", "local_rules.csv", "policy_cases.csv")
VALID_VERSIONS = ("V1", "V2", "V3", "V4")


def _csv(path):
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _read_state():
    if not STATE_FILE.exists():
        return {"active_version": "V1", "history": [], "updated_at": None}
    try:
        data = json.loads(STATE_FILE.read_text(encoding="utf-8"))
        if data.get("active_version") not in VALID_VERSIONS:
            raise ValueError("invalid active version")
        data.setdefault("history", [])
        return data
    except Exception:
        # A corrupt state file must not activate an unknown policy.
        return {"active_version": "V1", "history": [], "updated_at": None, "warning": "Policy state file was invalid; safe V1 defaults are active."}


def active_version():
    with LOCK:
        return _read_state()["active_version"]


def snapshot_path(version=None):
    version = version or active_version()
    return VERSIONS / version


def read_active_csv(filename):
    version = active_version()
    if version != "V1":
        path = snapshot_path(version) / filename
        if path.exists():
            return _csv(path)
    return []


def policy_fields(version=None):
    version = version or active_version()
    if version == "V1": return []
    path = snapshot_path(version) / "fields.csv"
    return _csv(path) if path.exists() else []


def validate_snapshot(version):
    if version not in ("V2", "V3", "V4"):
        return {"valid": False, "errors": ["Only V2, V3 and V4 are update snapshots."]}
    folder = snapshot_path(version)
    errors=[]; counts={}
    missing=[name for name in REQUIRED_FILES if not (folder/name).is_file()]
    if missing: return {"valid":False,"errors":["Missing required files: "+", ".join(missing)],"counts":{}}
    try:
        depts=_csv(folder/"department_directory.csv"); fields=_csv(folder/"fields.csv")
        cats=_csv(folder/"grievance_category_master.csv"); rules=_csv(folder/"local_rules.csv")
        cases=_csv(folder/"policy_cases.csv")
    except Exception as exc:
        return {"valid":False,"errors":[f"CSV parsing failed: {exc}"],"counts":{}}
    counts={"departments":len(depts),"fields":len(fields),"categories":len(cats),"local_rules":len(rules),"test_cases":len(cases)}
    def unique(rows,key,label):
        vals=[str(r.get(key," ")).strip().casefold() for r in rows]
        dup=sorted({x for x in vals if x and vals.count(x)>1})
        if dup: errors.append(f"Duplicate {label}: {', '.join(dup[:8])}")
        if any(not x for x in vals): errors.append(f"Blank {label} value found")
    unique(depts,"department_id","department IDs"); unique(fields,"field_id","field IDs"); unique(cats,"category_id","category IDs")
    dept_ids={r.get("department_id","").strip() for r in depts}
    field_ids={r.get("field_id","").strip() for r in fields}
    cat_ids={r.get("category_id","").strip() for r in cats}
    unique(rules,"_unused","local rule IDs") if False else None
    seen=set()
    for i,r in enumerate(cats,2):
        if r.get("responsible_department_id","").strip() not in dept_ids: errors.append(f"Category row {i}: unknown department {r.get('responsible_department_id')}")
        for flag in ("sensitive","identity_hiding","auto_resolution_allowed"):
            if str(r.get(flag,"")).strip().lower() not in ("true","false"): errors.append(f"Category row {i}: {flag} must be True or False")
        try:
            if float(r.get("sla_days","0"))<=0: raise ValueError()
        except Exception: errors.append(f"Category row {i}: SLA must be positive")
        required=[x for x in r.get("required_fields","").split("|") if x]
        for f in required:
            if f not in field_ids: errors.append(f"Category row {i}: unknown required field '{f}'")
        protected=(str(r.get("sensitive","")).lower()=="true" or str(r.get("identity_hiding","")).lower()=="true")
        auto=str(r.get("auto_resolution_allowed","")).lower()=="true"
        if protected and auto: errors.append(f"Category row {i}: protected category cannot allow auto-resolution")
        if r.get("evidence_mode", "original") not in ("original", "before_after", "officer_note"):
            errors.append(f"Category row {i}: unsupported evidence_mode {r.get('evidence_mode')}")
        if version=="V4":
            parts=r.get("escalation_hours","").split("|")
            try:
                if len(parts)!=2 or min(float(x) for x in parts)<=0: raise ValueError()
            except Exception: errors.append(f"Category row {i}: escalation_hours must contain two positive hour values")
    for i,r in enumerate(rules,2):
        key=(r.get("category_id","").strip(),r.get("taluka","").strip().casefold())
        if key in seen: errors.append(f"Local rules row {i}: duplicate category/taluka key")
        seen.add(key)
        if key[0] not in cat_ids: errors.append(f"Local rules row {i}: unknown category {key[0]}")
        if r.get("department_id","").strip() not in dept_ids: errors.append(f"Local rules row {i}: unknown department {r.get('department_id')}")
        try:
            if float(r.get("sla_days","0"))<=0: raise ValueError()
        except Exception: errors.append(f"Local rules row {i}: SLA must be positive")
        if str(r.get("require_review","")).strip().lower() not in ("true","false"):
            errors.append(f"Local rules row {i}: require_review must be True or False")
    valid_types={"text","integer","boolean","enum"}
    for i,r in enumerate(fields,2):
        typ=r.get("type","").strip()
        if typ not in valid_types: errors.append(f"Field row {i}: unsupported type {typ}")
        constraint=r.get("constraint","").strip()
        if typ=="integer" and constraint:
            try:
                lo,hi=map(int,constraint.split(".."))
                if lo>hi: raise ValueError()
            except Exception: errors.append(f"Field row {i}: invalid integer constraint")
        if typ=="enum" and not constraint: errors.append(f"Field row {i}: enum requires choices")
    # Confirm the 8,000-row evaluation sheet is a test corpus, not an intake import.
    if len(cases)!=8000: errors.append(f"Expected 8,000 policy test cases; found {len(cases)}")
    known_talukas={r.get("taluka","").strip().casefold() for r in rules}
    for i,r in enumerate(cases,2):
        if r.get("category_id","") not in cat_ids: errors.append(f"Test case row {i}: unknown category")
        if r.get("state","") not in ("NEW","OPEN"): errors.append(f"Test case row {i}: state must be NEW or OPEN")
        if r.get("taluka","").strip().casefold() not in known_talukas: errors.append(f"Test case row {i}: unknown taluka")
        try: answers=json.loads(r.get("answers_json") or "{}")
        except Exception: errors.append(f"Test case row {i}: answers_json is invalid JSON"); continue
        if not isinstance(answers,dict): errors.append(f"Test case row {i}: answers_json must be an object")
    return {"valid":not errors,"errors":errors[:100],"error_count":len(errors),"counts":counts}


def apply_version(version):
    with LOCK:
        state=_read_state(); current=state["active_version"]
        if version==current: return {"ok":True,"already_active":True,"active_version":current,"validation":validate_snapshot(version)}
        expected={"V1":"V2","V2":"V3","V3":"V4"}.get(current)
        if version!=expected: return {"ok":False,"active_version":current,"error":f"Updates must be applied in order. Next allowed version is {expected or 'none'}."}
        validation=validate_snapshot(version)
        if not validation["valid"]: return {"ok":False,"active_version":current,"validation":validation,"error":"Policy validation failed; previous version remains active."}
        from datetime import datetime, timezone
        stamp=datetime.now(timezone.utc).isoformat()
        state["active_version"]=version; state["updated_at"]=stamp
        state.setdefault("history",[]).append({"version":version,"from":current,"applied_at":stamp,"counts":validation["counts"],"status":"APPLIED"})
        STATE_FILE.parent.mkdir(parents=True,exist_ok=True)
        fd,tmp=tempfile.mkstemp(prefix=".active_policy_",dir=str(STATE_FILE.parent))
        try:
            with os.fdopen(fd,"w",encoding="utf-8") as f: json.dump(state,f,indent=2)
            os.replace(tmp,STATE_FILE)
        finally:
            if os.path.exists(tmp): os.unlink(tmp)
        return {"ok":True,"active_version":version,"previous_version":current,"applied_at":stamp,"validation":validation}


def state_summary():
    with LOCK:
        state=_read_state(); version=state["active_version"]
        validation=validate_snapshot(version) if version!="V1" else {"valid":True,"counts":{"departments":20,"categories":"base master","test_cases":0}}
        return {**state,"validation":validation,"available_versions":["V2","V3","V4"]}


def validate_invalid_case(name):
    aliases={"duplicate_id":"duplicate_id.csv","unknown_department":"unknown_department.csv","unknown_field":"unknown_field.csv","unsafe_closure":"unsafe_closure.csv"}
    if name not in aliases: return {"valid":False,"error":"Unknown invalid test name."}
    path=VERSIONS/"invalid_V3"/aliases[name]
    rows=_csv(path); errors=[]
    if name=="duplicate_id":
        ids=[r.get("category_id","") for r in rows]
        if len(ids)!=len(set(ids)): errors.append("Duplicate category_id detected")
    elif name=="unknown_department":
        dept_ids={r.get("department_id","") for r in _csv(VERSIONS/"V3"/"department_directory.csv")}
        for i,r in enumerate(rows,2):
            if r.get("responsible_department_id","") not in dept_ids: errors.append(f"Row {i}: unknown department {r.get('responsible_department_id')}")
    elif name=="unknown_field":
        field_ids={r.get("field_id","") for r in _csv(VERSIONS/"V3"/"fields.csv")}
        for i,r in enumerate(rows,2):
            for field in r.get("required_fields","").split("|"):
                if field and field not in field_ids: errors.append(f"Row {i}: unknown required field {field}")
    elif name=="unsafe_closure":
        for i,r in enumerate(rows,2):
            if (r.get("sensitive","").lower()=="true" or r.get("identity_hiding","").lower()=="true") and r.get("auto_resolution_allowed","").lower()=="true": errors.append(f"Row {i}: protected category allows auto-resolution")
    return {"valid":not errors,"rejected":bool(errors),"errors":errors[:20],"error_count":len(errors)}


def validate_field_answer(version, field_id, value):
    if version == "V1": return True, ""
    fields={r["field_id"]:r for r in policy_fields(version)}
    spec=fields.get(field_id)
    if not spec: return False, f"Unknown field: {field_id}"
    if value is None or (isinstance(value,str) and not value.strip()): return False, f"Missing required answer: {spec.get('prompt',field_id)} ({field_id})"
    typ=spec.get("type"); constraint=spec.get("constraint","")
    if typ=="text":
        if not isinstance(value,str) or not value.strip(): return False, f"{field_id} must be non-empty text"
    elif typ=="integer":
        if isinstance(value,bool) or not isinstance(value,int): return False, f"{field_id} must be a whole JSON number"
        if constraint:
            lo,hi=map(int,constraint.split(".."))
            if not lo<=value<=hi: return False, f"{field_id} must be between {lo} and {hi}"
    elif typ=="boolean":
        if not isinstance(value,bool): return False, f"{field_id} must be true or false"
    elif typ=="enum":
        if value not in constraint.split("|"): return False, f"{field_id} must be one of: {constraint}"
    return True, ""


def validate_answers(version, category_id, answers):
    if not isinstance(answers, dict): return {"valid":False,"errors":["answers must be a JSON object"]}
    if version == "V1": return {"valid":True,"errors":[]}
    cats=_csv(snapshot_path(version)/"grievance_category_master.csv")
    cat=next((r for r in cats if r.get("category_id")==category_id),None)
    if not cat: return {"valid":False,"errors":["Unknown category for active policy"]}
    fields={r["field_id"]:r for r in policy_fields(version)}
    errors=[]
    for field_id in [x for x in cat.get("required_fields","").split("|") if x]:
        ok,message=validate_field_answer(version,field_id,answers.get(field_id))
        if not ok: errors.append(message)
    return {"valid":not errors,"errors":errors}

