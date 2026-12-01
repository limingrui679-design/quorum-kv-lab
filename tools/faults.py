"""Exercise acknowledged writes, leader loss, a minority partition and durable recovery."""
import argparse
import concurrent.futures
import gzip
import json
from pathlib import Path
import subprocess
import time
from cluster import CLOCK,ROOT,Cluster,check_history,save_history,write_json

def run(out):
    out.mkdir(parents=True,exist_ok=True)
    history=[];events=[];evidence={}
    with Cluster("adaptive") as c:
        def event(label):
            events.append({"event":label,"time_ms":round((CLOCK()-c.origin)/1e6,3),"members":c.statuses()})
        def op(i,kind,key,value="",**kwargs):
            cmd={"id":i,"op":kind,"key":key,"value":value}
            r=c.invoke(cmd,**kwargs);history.append(r);return r
        def read(i,key,expected):
            r=op(i,"get",key)
            assert (r["found"],r["read_value"])==((False,"") if expected is None else (True,expected)),(i,r)
        event("first leader elected")
        old=c.find_leader()
        op("ack","put","marker","durable")
        acknowledge=history[-1]["end"]
        c.kill(old)
        killed=CLOCK()-c.origin
        event("acknowledged writer killed")
        successor=c.find_leader()
        elected=CLOCK()-c.origin
        assert successor!=old
        read("post-crash","marker","durable")
        evidence["confirmed_write_after_leader_kill"]=True
        evidence["ack_to_kill_ms"]=(killed-acknowledge)/1e6
        evidence["kill_to_observed_successor_ms"]=(elected-killed)/1e6
        event("successor returned the confirmed write")
        c.start(old)
        deadline=time.monotonic()+5
        while time.monotonic()<deadline:
            all_nodes=c.statuses()
            if len(all_nodes)==3 and all_nodes[old]["commit"]>=all_nodes[successor]["commit"]:break
            time.sleep(.02)
        else:raise AssertionError("restarted replica did not catch up")
        event("restarted node caught up")

        # A timed-out minority request remains pending until an idempotent retry
        # receives a reply. The checker sees its complete invocation interval.
        isolated=c.find_leader();c.isolate(isolated,True)
        candidate={"id":"minority","op":"put","key":"fork","value":"retried"}
        initial=CLOCK()-c.origin
        with concurrent.futures.ThreadPoolExecutor(1) as ex:
            future=ex.submit(c.send,isolated,"/op",candidate)
            replacement=c.find_leader();c.fast_leader=replacement
            op("majority-marker","put","majority","survived")
            read("during-partition","fork",None)
            ack=future.result(timeout=4)
        assert not ack.get("ok"),"isolated leader acknowledged a fresh command"
        evidence["minority_reply"]=ack
        event("majority committed while isolated leader had a conflicting suffix")
        c.isolate(isolated,False)
        read("before-resend","fork",None)
        r=c.invoke(candidate,call=initial)
        r["attempts"]+=1;history.append(r)
        read("once-retried","fork","retried")
        # A repeated old request must leave a newer value intact.
        op("replace","put","fork","newer")
        repeated=c.send(c.find_leader(),"/op",candidate)
        assert repeated.get("ok")
        read("idempotent-write","fork","newer")
        old_read={"id":"once-retried","op":"get","key":"fork","value":""}
        retried=c.send(c.find_leader(),"/op",old_read)
        assert retried.get("found") and retried.get("value")=="retried"
        evidence["duplicates_preserved_original_read_and_later_write"]=True
        event("partition healed and duplicate commands preserved the original responses")

        operations=[{"id":f"concurrent-{i}","op":("put" if i%5<2 else ("delete" if i%13==0 else "get")),
                     "key":f"busy-{i%4}","value":f"v{i}" if i%5<2 else ""} for i in range(360)]
        with concurrent.futures.ThreadPoolExecutor(1) as ex:
            pending=ex.submit(c.dispatch,operations,12,"fault")
            until=time.monotonic()+3
            while time.monotonic()<until:
                if c.statuses()[c.fast_leader]["commands"]>=35:break
                time.sleep(.001)
            live_leader=c.find_leader();c.kill(live_leader)
            history+=pending.result(timeout=12)
        c.start(live_leader)
        event("completed 360 contended client operations across a second leader exit")
        for i in list(c.processes):c.kill(i)
        for i in range(3):c.start(i)
        c.fast_leader=c.find_leader()
        read("cold-marker","marker","durable");read("cold-majority","majority","survived")
        read("cold-replacement","fork","newer")
        evidence["all_nodes_recovered_from_durable_journals"]=True
        event("all three nodes restarted from their own journals")
    hist=out/"fault-history.jsonl.gz";save_history(hist,history)
    evidence["independent_history_check"]=check_history(hist)
    # The stale read is an intentionally invalid control for the checker.
    control=out/"negative-control.jsonl.gz"
    modified=[dict(row) for row in history]
    sample=next(row for row in modified if row["id"]=="cold-marker")
    sample["found"],sample["read_value"]=False,""
    save_history(control,modified)
    check=subprocess.run([ROOT/"bin/checkhistory",control],capture_output=True,text=True)
    if check.returncode==0 or "Illegal" not in check.stderr:
        raise AssertionError(f"negative control unexpectedly passed or was unclassified: {check.stderr}")
    evidence["stale_read_control"]=check.stderr.strip()
    write_json(out/"faults.json",{"events":events,"evidence":evidence,"logical_operations":len(history)})
    print(json.dumps(evidence,indent=2),flush=True)

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--out",type=Path,required=True)
    run(p.parse_args().out)
