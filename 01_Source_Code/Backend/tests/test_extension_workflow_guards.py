import os, tempfile
from unittest.mock import patch
from fastapi.testclient import TestClient
import main, agentic


def test_linked_tasks_and_policy_evidence_block_early_resolution():
    fd, path = tempfile.mkstemp(suffix=".db"); os.close(fd)
    main_patch=patch.object(main,"DB",path); agent_patch=patch.object(agentic,"DB",path)
    main_patch.start(); agent_patch.start()
    token="extension-guard-supervisor"
    try:
        main.init_db(); agentic.init_agent_db(); agentic.STORE.load()
        main.AUTH_SESSIONS[token]={"role":"supervisor","identifier":"supervisor@test","department":"District Oversight","expires":9999999999}
        with main.db() as c:
            gid=main.add_grievance(c,"Test Citizen","English","WATER","Water leak near Ward 4","Ward 4","Medium",seed=True)
            c.execute("INSERT INTO grievance_tasks(id,grievance_id,title,department,owner,deadline,status,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?)",("TSK-TEST-1",gid,"Repair leak","Water Department","Duty Officer","2026-12-31T10:00:00","Pending","2026-12-30T00:00:00","2026-12-30T00:00:00"))
        agentic.STORE.cats["WATER"]={"auto":True,"sensitive":False,"identity_hiding":False,"evidence_mode":"before_after"}
        client=TestClient(main.app); headers={"Authorization":"Bearer "+token}
        blocked=client.post(f"/api/grievances/{gid}/status",headers=headers,json={"status":"Resolved","resolution_note":"Fixed"})
        assert blocked.status_code==409 and "linked department tasks" in blocked.text
        with main.db() as c: c.execute("UPDATE grievance_tasks SET status='Completed' WHERE id='TSK-TEST-1'")
        no_photos=client.post(f"/api/officer/tickets/{gid}/review",headers=headers,json={"action":"resolve","resolution":"Repair completed"})
        assert no_photos.status_code==409 and "before-repair and after-repair" in no_photos.text
        with main.db() as c:
            for kind in ("before","after"):
                c.execute("INSERT INTO grievance_field_evidence(id,grievance_id,evidence_type,filename,mime_type,image_data,latitude,longitude,location_accuracy,captured_at,uploaded_by,uploaded_at,content_sha256,perceptual_hash) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",(f"EV-{kind}",gid,kind,f"{kind}.png","image/png",b"test-image",19.1,77.3,10,"2026-12-30T01:00:00","officer","2026-12-30T01:00:00",kind,""))
        resolved=client.post(f"/api/officer/tickets/{gid}/review",headers=headers,json={"action":"resolve","resolution":"Repair completed after site inspection"})
        assert resolved.status_code==200
        with main.db() as c:
            status=c.execute("SELECT status FROM grievances WHERE id=?",(gid,)).fetchone()["status"]
        assert status=="Resolved"
    finally:
        main.AUTH_SESSIONS.pop(token,None)
        agentic.STORE.load()
        main_patch.stop(); agent_patch.stop()
        try: os.remove(path)
        except OSError: pass
