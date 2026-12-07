#!/usr/bin/env python3
"""Bounded hourly recruitment scan. No personal information in logs or payload."""
import concurrent.futures, datetime, hashlib, json, os, time, requests
import radar
from pathlib import Path

ROOT=Path(__file__).resolve().parent
SOURCES=json.loads((ROOT/"sources.json").read_text())
PROFILE=json.loads((ROOT/"profile.json").read_text())
START=time.monotonic()
URL="https://govjob-radar-free.vercel.app/api/dashboard"
def check(source):
    jobs=[]
    try:
        with requests.Session() as s:
            s.headers["User-Agent"]="GovJobRadar/2.0 personal recruitment monitor"
            _,_,raw,final=radar.download(s,source["url"],source["url"],2*1024*1024)
            items=radar.extract(raw,dict(source,url=final))
        items.sort(key=lambda i:radar.classify(i["title"],i["context"],PROFILE)[0],reverse=True)
        for i in items[:8]:
            deadline,exam,vac,qual,age=radar.fields(i["title"],i["context"],"",i.get("range_dates",False))
            jobs.append(dict(id=hashlib.sha256(i["url"].encode()).hexdigest()[:24],title=i["title"][:400],url=i["url"][:1200],source=source["name"],category=source["category"],deadline=deadline,vacancies=vac,qualification=qual))
        return jobs,dict(id=source["id"],name=source["name"],status="ok" if jobs else "review: no parseable notices",count=len(jobs))
    except Exception:
        return [],dict(id=source["id"],name=source["name"],status="error: source unavailable",count=0)
def main():
    # Core recruitment boards plus eight rotating sources; bounded runner usage.
    core=[s for s in SOURCES if s["id"] in {"upsc","ssc","rrb","mpesb","mppsc","isro"}]
    others=[s for s in SOURCES if s not in core]
    hour=int(time.time()//3600)
    off=(hour*8)%len(others)
    selected=core+(others+others)[off:off+8]
    jobs=[]; health=[]
    with concurrent.futures.ThreadPoolExecutor(max_workers=14) as pool:
        for future in concurrent.futures.as_completed([pool.submit(check,s) for s in selected]):
            found,status=future.result()
            jobs.extend(found);health.append(status)
    # Never output the OIDC token, profile, or full payload to Actions logs.
    oidc_url=os.environ["ACTIONS_ID_TOKEN_REQUEST_URL"]
    token=requests.get(oidc_url,params={"audience":"govjob-radar-free"},headers={"Authorization":"Bearer "+os.environ["ACTIONS_ID_TOKEN_REQUEST_TOKEN"]},timeout=10)
    token.raise_for_status()
    response=requests.post(URL,headers={"Authorization":"Bearer "+token.json()["value"]},json={"jobs":jobs[:112],"sources":health},timeout=20)
    if not response.ok:
        raise RuntimeError("Dashboard upload failed: HTTP "+str(response.status_code))
    print("Uploaded",len(jobs),"notice leads;",len(health),"sources checked;",sum(x["status"]=="ok" for x in health),"returned notices.")
if __name__=="__main__": main()
