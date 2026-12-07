#!/usr/bin/env python3
"""GovJob Radar: single-user, persistent recruitment monitor."""
import base64, argparse, concurrent.futures, datetime as dt, hashlib, io, json, logging, os, re, secrets, sqlite3, subprocess, sys, threading, time, shutil
from pathlib import Path
from contextlib import contextmanager
from urllib.parse import urljoin, urlsplit, urlunsplit, parse_qs
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo
import requests
from bs4 import BeautifulSoup
from pypdf import PdfReader
ROOT=Path(__file__).resolve().parent
DATA=Path(os.environ.get('RADAR_DATA',ROOT/'data'))
IST=ZoneInfo('Asia/Kolkata')
LOG=logging.getLogger('radar')
LOCK=threading.Lock(); WAKE=threading.Event(); STOP=threading.Event(); TOKEN=secrets.token_urlsafe(32)
USER_AGENT='GovJobRadar/1.0 (personal recruitment monitor; low frequency)'
RELEVANT=re.compile(r'\b(?:recruit(?:ment|ing)?|vacanc(?:y|ies)|advertisement|advt\.?|cen\b|rule\s?book|applications? invited|inviting applications|exam(?:ination)?|notification|engagement|appointment|career opportunities|job opportunities|AFCAT|CDS|CAPF|officer|engineer|scientist|assistant|technician|trainee|graduate|clerk|specialist|corrigendum|addendum|extension|indicative notice)\b|भर्ती|विज्ञापन|परीक्षा|रिक्ति|नियुक्ति',re.I)
NOISE=re.compile(r'\b(?:tender|procurement|annual general meeting|privacy policy|website policy|syllabus|answer key|objection tracker|admit card|call letter|shortlisted|shortlist|merit list|(?:final|written|exam|interview|provisional) results?|document verification|interview schedule|interview call|selected candidates|list of candidates|score card|cut.off marks|mock test|medical examination|refund|press release)\b',re.I)
UPDATE=re.compile(r'corrigendum|addendum|extension|extended|reopen|revised vacanc|exam date|examination date|schedule notice|tentative calendar|indicative notice|reschedul',re.I)
GENERIC=re.compile(r'^(?:click here(?: to .*?)?|read more|view(?: details)?|download(?: advertisement| pdf)?|details|apply(?: online)?|english|hindi|pdf|advertisement|notification|rulebook|more|link|download करें)(?:\s*\(.*?\))?$',re.I)
DATE_RE=r'(?:\d{1,2}[./-]\d{1,2}[./-]\d{4}|\d{1,2}[ -][A-Za-z]{3,9}[ ,.-]+\d{4}|[A-Za-z]{3,9}\s+\d{1,2},?\s+\d{4}|\d{4}-\d{2}-\d{2})'
DEADLINE=re.compile(r'(?:last\s+date(?:\s+(?:for|of|to)\s+[^:;\n]{1,65})?|closing\s+date|end\s+date|apply\s+(?:by|before)|applications?\s+(?:close|end)(?:s)?|registration\s+(?:closes|ends|end date)|(?:application|registration)\s+(?:deadline|closing date)|अंतिम तिथि)\s*[:–—\- ]*('+DATE_RE+r')',re.I)
DATE_RX=re.compile(DATE_RE,re.I)
EXAM_DATE=re.compile(r'(?:exam(?:ination)?\s+date|date\s+of\s+(?:the\s+)?exam(?:ination)?|scheduled\s+(?:on|for))\s*[:–—\- ]*('+DATE_RE+r')',re.I)
VACANCIES=re.compile(r'\b(?:total\s+(?:number\s+of\s+)?(?:vacancies|posts)|number\s+of\s+vacancies|no\.?\s+of\s+vacancies)\s*[:–—\- ]+([\d,]+)\b|\b([\d,]+)\s+(?:vacancies|posts)\b',re.I)
QUAL=re.compile(r'\b(?:B\.?\s*Tech|B\.?\s*E\.?\b|Bachelor(?:[’\']s)?(?:\s+degree)?|graduat(?:e|ion)|engineering degree|computer science|information technology|M\.?\s*Tech|diploma|ITI|MBBS|CA|LLB|master(?:[’\']s)? degree)\b',re.I)
AGE=re.compile(r'\b(?:upper age limit|maximum age|age limit|age as on)\s*[:–—\- ]*([^.;\n]{1,90})',re.I)

def now(): return dt.datetime.now(IST).isoformat(timespec='seconds')
def today(): return dt.datetime.now(IST).date().isoformat()
def clean(s): return re.sub(r'\s+',' ',s or '').strip()
def sha(s): return hashlib.sha256(s.encode() if isinstance(s,str) else s).hexdigest()
def canonical(url):
 p=urlsplit(url); return urlunsplit((p.scheme.lower(),p.netloc.lower(),p.path,p.query,''))
def dateval(s):
 s=clean(s).replace(',','')
 for fmt in ('%d/%m/%Y','%d-%m-%Y','%d.%m.%Y','%d %b %Y','%d %B %Y','%d-%b-%Y','%d-%B-%Y','%b %d %Y','%B %d %Y','%Y-%m-%d'):
  try: return dt.datetime.strptime(s,fmt).date().isoformat()
  except ValueError: pass
 return None

def load_json(name):
 p=DATA/name
 return json.loads((p if p.exists() else ROOT/name).read_text())
def profile(): return load_json('profile.json')
def sources(): return load_json('sources.json')
@contextmanager
def db():
 DATA.mkdir(parents=True,exist_ok=True)
 c=sqlite3.connect(DATA/'radar.sqlite3',timeout=30); c.row_factory=sqlite3.Row; c.execute('PRAGMA busy_timeout=30000')
 try:
  with c: yield c
 finally: c.close()

def init():
 with db() as c:
  c.executescript('''PRAGMA journal_mode=WAL;
 CREATE TABLE IF NOT EXISTS jobs(id TEXT PRIMARY KEY,source_id TEXT NOT NULL,source TEXT NOT NULL,category TEXT NOT NULL,title TEXT NOT NULL,url TEXT NOT NULL,source_url TEXT NOT NULL,context TEXT NOT NULL,deadline TEXT,exam_date TEXT,vacancies TEXT,qualification TEXT,age_limit TEXT,kind TEXT NOT NULL,score INTEGER NOT NULL,reason TEXT NOT NULL,first_seen TEXT NOT NULL,last_seen TEXT NOT NULL,updated_at TEXT NOT NULL,fingerprint TEXT NOT NULL,doc_hash TEXT,doc_note TEXT,bookmarked INTEGER DEFAULT 0,applied INTEGER DEFAULT 0);
 CREATE INDEX IF NOT EXISTS jobs_score ON jobs(score,updated_at);
 CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY AUTOINCREMENT,job_id TEXT,kind TEXT,at TEXT,title TEXT,FOREIGN KEY(job_id) REFERENCES jobs(id));
 CREATE TABLE IF NOT EXISTS health(source_id TEXT PRIMARY KEY,name TEXT,url TEXT,status TEXT,last_checked TEXT,last_success TEXT,items INTEGER,error TEXT);
 CREATE TABLE IF NOT EXISTS runs(id INTEGER PRIMARY KEY AUTOINCREMENT,started TEXT,finished TEXT,new_count INTEGER DEFAULT 0,changed_count INTEGER DEFAULT 0,ok_count INTEGER DEFAULT 0,error_count INTEGER DEFAULT 0);
 CREATE TABLE IF NOT EXISTS documents(url TEXT PRIMARY KEY,etag TEXT,last_modified TEXT,hash TEXT,text TEXT,note TEXT,checked TEXT);
 ''')

def url_allowed(url,base):
 p=urlsplit(url); b=urlsplit(base)
 a=p.hostname or ''; domain=(b.hostname or '').removeprefix('www.')
 return p.scheme in ('https','http') and (a==domain or a.endswith('.'+domain) or a.removeprefix('www.')==domain)

def extract(html,source):
 soup=BeautifulSoup(html,'html.parser')
 for tag in soup.select('script,style,nav,footer,header,noscript'): tag.decompose()
 root=soup.select_one(source.get('selector','main')) or soup.select_one('[role=main]') or soup
 out={}
 def add(title,link,context,range_dates=False):
  title=clean(title); context=clean(context)[:2200]; link=canonical(link)
  if len(title)<10 or len(title)>550 or not RELEVANT.search(title): return
  if NOISE.search(title) and not UPDATE.search(title): return
  if not url_allowed(link,source['url']) or link==canonical(source['url']) and not source.get('allow_page'): return
  if re.search(r'\.(?:jpg|png|gif|css|js|zip|xlsx?)(?:$|\?)',link,re.I): return
  key=link+'|'+title.casefold() if link==canonical(source['url']) else link
  if key in out and len(out[key]['title'])>=len(title): return
  out[key]={'title':title,'url':link,'context':context,'range_dates':range_dates}
 for tr in root.select('tr'):
  cells=tr.find_all(['td','th'],recursive=False)
  if len(cells)<2 or not tr.find('td'): continue
  texts=[clean(x.get_text(' ',strip=True)) for x in cells]; context=' | '.join(texts)
  possible=[x for x in texts if RELEVANT.search(x) and len(x)>=10 and not GENERIC.fullmatch(x) and len(x)<550]
  if not possible: continue
  title=possible[0]
  for a in tr.select('a[href]'):
   link=urljoin(source['url'],a['href']); label=clean(a.get_text(' ',strip=True))
   if RELEVANT.search(label) and len(label)>15 and not GENERIC.fullmatch(label): candidate=label
   else: candidate=title
   if re.search(r'apply|registration|login|result|admit card|syllabus|answer key',label,re.I) and not re.search(r'advertisement|notification|recruitment',label,re.I): continue
   add(candidate,link,context,source.get('date_range',False))
 for a in root.select('a[href]'):
  if a.find_parent('tr'): continue
  label=clean(a.get_text(' ',strip=True) or a.get('title','')); link=urljoin(source['url'],a['href'])
  parent=a.find_parent(['li','article','section','p','div'])
  context=clean(parent.get_text(' ',strip=True)) if parent else label
  if len(context)>900: context=label
  title=label
  if GENERIC.fullmatch(label) or len(label)<10:
   head=parent.find(['h2','h3','h4','h5']) if parent else None
   if head: title=clean(head.get_text(' ',strip=True))
   elif parent and len(context)<350: title=context
   else: continue
  if title and RELEVANT.search(title): add(title,link,context)
 for h in root.select('h2,h3,h4,h5'):
  title=clean(h.get_text(' ',strip=True))
  if not RELEVANT.search(title) or NOISE.search(title) or len(title)<15: continue
  parent=h.parent
  if not parent or len(clean(parent.get_text(' ',strip=True)))>1800: continue
  for a in parent.select('a[href]'):
   label=clean(a.get_text(' ',strip=True)); link=urljoin(source['url'],a['href'])
   if re.search(r'advertisement|notification|details|download|pdf',label,re.I) and not NOISE.search(label): add(title,link,clean(parent.get_text(' ',strip=True)))
 return list(out.values())

def classify(title,context,p):
 text=(title+' '+context).lower(); t=title.lower(); matches=[x for x in p['priority_terms'] if re.search(r'(?<!\w)'+re.escape(x.lower())+r'(?!\w)',text)]
 excluded=[x for x in p['exclude_terms'] if x.lower() in t]
 score=30+min(50,12*len(matches)); why=[]
 if matches: why.append('Matches: '+', '.join(matches[:6]))
 if re.search(r'\b(regular|permanent|direct recruitment|graduate|fresher)\b',t,re.I): score+=10; why.append('Direct/graduate/regular wording')
 if excluded: score=5; why.append('Lower priority: '+', '.join(excluded))
 if re.search(r'\b(?:experienced|senior manager|general manager|chief manager|director|medical officer|professor|specialist doctor)\b',t): score=min(score,20); why.append('Experience/specialized role: check notice')
 if not matches: why.append('Eligibility and degree not confirmed')
 if re.search(r'computer science|information technology|\bcse\b|\bit officer\b',text): score=min(100,score+10)
 return min(100,score),'; '.join(why)

def fields(title,context,doc,range_dates=False):
 text=clean(context)+' '+doc[:120000]; deadline=None
 m=DEADLINE.search(text)
 if m: deadline=dateval(m.group(1))
 if not deadline and range_dates:
  ds=[dateval(x.group()) for x in DATE_RX.finditer(context)]; ds=[x for x in ds if x]
  if len(ds)==2 and ds[0]<=ds[1]: deadline=ds[1]
 m=EXAM_DATE.search(text); exam=dateval(m.group(1)) if m else None
 m=VACANCIES.search(title+' '+text); vacancies=(m.group(1) or m.group(2)) if m else None
 quals=list(dict.fromkeys(clean(x.group()) for x in QUAL.finditer(text)))[:9]
 m=AGE.search(text); age=clean(m.group(1)) if m else None
 return deadline,exam,vacancies,', '.join(quals) or None,age

def session():
 s=requests.Session(); s.headers['User-Agent']=USER_AGENT; return s

def download(s,url,base,limit,headers=None):
 with s.get(url,timeout=(8,16),stream=True,headers=headers or {},allow_redirects=True) as r:
  if not url_allowed(r.url,base): raise ValueError('Redirected outside configured official domain')
  if r.status_code==304: return r.status_code,r.headers,b'',r.url
  r.raise_for_status(); data=bytearray()
  for chunk in r.iter_content(65536):
   data.extend(chunk)
   if len(data)>limit: raise ValueError('Response exceeds size limit')
  return r.status_code,r.headers,bytes(data),r.url

def render_page(url):
 try: from playwright.sync_api import sync_playwright
 except ImportError: raise RuntimeError('JavaScript browser not installed')
 with sync_playwright() as p:
  browser=p.chromium.launch(headless=True, **({'executable_path':shutil.which('chromium')} if not Path(p.chromium.executable_path).exists() and shutil.which('chromium') else {}))
  try:
   page=browser.new_page(user_agent=USER_AGENT); page.goto(url,wait_until='domcontentloaded',timeout=25000); page.wait_for_timeout(3500)
   if not url_allowed(page.url,url): raise ValueError('Browser redirected outside official domain')
   return page.content()
  finally: browser.close()

def document(s,url,base):
 with db() as c: row=c.execute('SELECT * FROM documents WHERE url=?',(url,)).fetchone()
 headers={}
 if row:
  if row['etag']: headers['If-None-Match']=row['etag']
  if row['last_modified']: headers['If-Modified-Since']=row['last_modified']
 try:
  status,h,data,_=download(s,url,base,12*1024*1024,headers)
  if status==304 and row: return row['hash'],row['text'],row['note']
  digest=sha(data)
  if row and digest==row['hash']: return row['hash'],row['text'],row['note']
  if data[:5]!=b'%PDF-': return None,'','Not a PDF response'
  reader=PdfReader(io.BytesIO(data)); text='\n'.join(page.extract_text() or '' for page in reader.pages[:12])[:150000]
  note='PDF text extracted (first 12 pages)' if len(clean(text))>30 else 'Scanned PDF: manual review required'
  with db() as c: c.execute('INSERT OR REPLACE INTO documents VALUES(?,?,?,?,?,?,?)',(url,h.get('ETag'),h.get('Last-Modified'),digest,text,note,now()))
  return digest,text,note
 except Exception as e:
  if row: return row['hash'],row['text'],'PDF refresh failed; cached text: '+str(e)[:160]
  return None,'','PDF unavailable: '+str(e)[:160]

def fetch(source,p):
 s=session(); items=[]; warning=[]
 try:
  try:
   _,_,raw,final_url=download(s,source['url'],source['url'],5*1024*1024)
   items=extract(raw,dict(source,url=final_url))
  except Exception as e:
   if not source.get('render'): raise
   warning.append('HTTP: '+str(e)[:100])
  if not items and source.get('render'):
   items=extract(render_page(source['url']),source)
  if source.get('follow'):
   for item in list(items)[:5]:
    if '.pdf' in item['url'].lower(): continue
    try:
     _,_,raw,_=download(s,item['url'],source['url'],4*1024*1024)
     child=dict(source,url=item['url'],follow=False)
     items.extend(extract(raw,child)[:30])
    except Exception as e: warning.append('Detail page: '+str(e)[:90])
  unique={i['url']:i for i in items}; items=list(unique.values())[:160]
  if not items: return source,[], 'review','No parseable recruitment links; page may be empty, changed or blocked. '+('; '.join(warning))[:400]
  items.sort(key=lambda i:classify(i['title'],i['context'],p)[0],reverse=True)
  budget=int(p.get('max_documents_per_source',10))
  pdfs=[i for i in items if '.pdf' in i['url'].lower()]; selected=set()
  if pdfs and budget>0:
   offset=(int(time.time()//3600)*budget)%len(pdfs)
   selected={i['url'] for i in (pdfs+pdfs)[offset:offset+min(budget,len(pdfs))]}
  for i in items:
   i.update(doc_hash=None,doc_text='',doc_note='Not a direct PDF; open official notice')
   if '.pdf' in i['url'].lower():
    if i['url'] in selected: i['doc_hash'],i['doc_text'],i['doc_note']=document(s,i['url'],source['url'])
    else:
     with db() as c: cache=c.execute('SELECT hash,text,note FROM documents WHERE url=?',(i['url'],)).fetchone()
     if cache: i['doc_hash'],i['doc_text'],i['doc_note']=cache
     else: i['doc_note']='PDF queued for a later scan'
  if any('failed' in i['doc_note'] or 'unavailable' in i['doc_note'] for i in items): warning.append('One or more PDFs unavailable; inspect notice details')
  return source,items,'partial' if warning else 'ok','; '.join(warning)[:500]
 except Exception as e: return source,[], 'error',str(e)[:500]
 finally: s.close()

def save(source,items,p):
 added=changed=0; stamp=now()
 with db() as c:
  for i in items:
   title=i['title']; url=i['url']; jid=sha(url)[:24]; old=c.execute('SELECT * FROM jobs WHERE id=?',(jid,)).fetchone()
   if old and old['source_id']!=source['id']: continue
   doc_hash=i.get('doc_hash') or (old['doc_hash'] if old else None)
   doc=i.get('doc_text',''); context=i['context']; deadline,exam,vac,qual,age=fields(title,context,doc,i.get('range_dates',False))
   if old and not doc and old['doc_hash']:
    deadline=deadline or old['deadline']; exam=exam or old['exam_date']; vac=vac or old['vacancies']; qual=qual or old['qualification']; age=age or old['age_limit']
   score,why=classify(title,context+' '+doc[:30000],p)
   kind='update' if UPDATE.search(title) else 'recruitment'
   fp=sha(json.dumps([title,context,doc_hash,deadline,exam,vac,qual,age],ensure_ascii=False))
   updated=stamp if not old or old['fingerprint']!=fp else old['updated_at']
   values=(source['id'],source['name'],source['category'],title,url,source['url'],context,deadline,exam,vac,qual,age,kind,score,why,stamp if not old else old['first_seen'],stamp,updated,fp,doc_hash,i.get('doc_note',''))
   c.execute('''INSERT INTO jobs(id,source_id,source,category,title,url,source_url,context,deadline,exam_date,vacancies,qualification,age_limit,kind,score,reason,first_seen,last_seen,updated_at,fingerprint,doc_hash,doc_note) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET source_id=excluded.source_id,source=excluded.source,category=excluded.category,title=excluded.title,url=excluded.url,source_url=excluded.source_url,context=excluded.context,deadline=excluded.deadline,exam_date=excluded.exam_date,vacancies=excluded.vacancies,qualification=excluded.qualification,age_limit=excluded.age_limit,kind=excluded.kind,score=excluded.score,reason=excluded.reason,last_seen=excluded.last_seen,updated_at=excluded.updated_at,fingerprint=excluded.fingerprint,doc_hash=excluded.doc_hash,doc_note=excluded.doc_note''',(jid,*values))
   if not old: added+=1; c.execute('INSERT INTO events(job_id,kind,at,title) VALUES(?,?,?,?)',(jid,'new',stamp,title))
   elif fp!=old['fingerprint']: changed+=1; c.execute('INSERT INTO events(job_id,kind,at,title) VALUES(?,?,?,?)',(jid,'updated',stamp,title))
 return added,changed

def scan():
 if not LOCK.acquire(blocking=False): return False
 try:
  p=profile(); configured=sources(); stamp=now(); a=b=ok=errors=0
  with db() as c:
   prior=c.execute('SELECT COUNT(*) FROM runs WHERE finished IS NOT NULL AND ok_count>0').fetchone()[0]
   rid=c.execute('INSERT INTO runs(started) VALUES(?)',(stamp,)).lastrowid
  with concurrent.futures.ThreadPoolExecutor(max_workers=5) as pool:
   futures=[pool.submit(fetch,s,p) for s in configured]
   for future in concurrent.futures.as_completed(futures):
    source,items,status,err=future.result()
    if status in ('ok','partial'):
     try: n,u=save(source,items,p); a+=n;b+=u;ok+=1
     except Exception as e: status='error';err='Database: '+str(e)[:300];errors+=1
    else: errors+=1
    checked=now()
    with db() as c:
     c.execute('''INSERT INTO health VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(source_id) DO UPDATE SET name=excluded.name,url=excluded.url,status=excluded.status,last_checked=excluded.last_checked,last_success=COALESCE(excluded.last_success,health.last_success),items=excluded.items,error=excluded.error''',(source['id'],source['name'],source['url'],status,checked,checked if status in ('ok','partial') else None,len(items),err))
    LOG.info('%s: %s (%d items) %s',source['id'],status,len(items),err)
  with db() as c: c.execute('UPDATE runs SET finished=?,new_count=?,changed_count=?,ok_count=?,error_count=? WHERE id=?',(now(),a,b,ok,errors,rid))
  if prior and (a or b) and p.get('mac_notifications') and sys.platform=='darwin':
   try: subprocess.run(['/usr/bin/osascript','-e',f'display notification "{a} new, {b} changed notices. Open GovJob Radar to review." with title "GovJob Radar"'],timeout=10,check=False)
   except Exception: LOG.exception('Notification failed')
  return True
 finally: LOCK.release()

def schedule():
 while not STOP.is_set():
  try:
   with db() as c: last=c.execute('SELECT started FROM runs ORDER BY id DESC LIMIT 1').fetchone()
   interval=max(15,int(profile().get('interval_minutes',60)))*60
   elapsed=(dt.datetime.now(IST)-dt.datetime.fromisoformat(last['started'])).total_seconds() if last else interval
   if WAKE.is_set() or elapsed>=interval:
    WAKE.clear(); scan(); continue
   WAKE.wait(min(60,max(1,interval-elapsed)))
  except Exception: LOG.exception('Scheduler cycle failed'); STOP.wait(30)

def status_of(row):
 if row['deadline']: return 'closed' if row['deadline']<today() else 'deadline listed'
 return 'unknown'

def api_state():
 p=profile(); configured=sources()
 with db() as c:
  rows=[dict(r) for r in c.execute('SELECT * FROM jobs ORDER BY updated_at DESC, score DESC')]; health={r['source_id']:dict(r) for r in c.execute('SELECT * FROM health')}; runs=[dict(r) for r in c.execute('SELECT * FROM runs ORDER BY id DESC LIMIT 15')]; events=[dict(r) for r in c.execute('SELECT * FROM events ORDER BY id DESC LIMIT 100')]
 for r in rows: r['status']=status_of(r)
 return {'jobs':rows,'sources':[health.get(s['id'],{'source_id':s['id'],'name':s['name'],'url':s['url'],'status':'pending','items':0}) for s in configured], 'runs':runs,'events':events,'profile':p,'running':LOCK.locked() or WAKE.is_set(),'server_time':now()}

class Handler(BaseHTTPRequestHandler):
 def send(self,data,status=200,typ='application/json; charset=utf-8'):
  if isinstance(data,(dict,list)): data=json.dumps(data,ensure_ascii=False).encode()
  if isinstance(data,str): data=data.encode()
  self.send_response(status); self.send_header('Content-Type',typ); self.send_header('Content-Length',str(len(data))); self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('Referrer-Policy','no-referrer'); self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self'; connect-src 'self'; object-src 'none'; frame-ancestors 'none'"); self.end_headers(); self.wfile.write(data)
 def valid_host(self):
  host=self.headers.get('Host','').lower()
  if host in (f'127.0.0.1:{self.server.server_port}',f'localhost:{self.server.server_port}'): return True
  allowed=[x.strip().lower() for x in os.environ.get('RADAR_ALLOWED_HOSTS','').split(',') if x.strip()]
  domain=(os.environ.get('RAILWAY_PUBLIC_DOMAIN') or os.environ.get('RENDER_EXTERNAL_HOSTNAME') or '').lower()
  if domain: allowed.append(domain)
  return bool(host and host in allowed)
 def authenticated(self):
  password=os.environ.get('RADAR_PASSWORD','')
  if not password: return os.environ.get('RADAR_BIND','127.0.0.1')=='127.0.0.1'
  expected='Basic '+base64.b64encode(('radar:'+password).encode()).decode()
  if secrets.compare_digest(self.headers.get('Authorization','').encode(),expected.encode()): return True
  self.send_response(401); self.send_header('WWW-Authenticate','Basic realm="GovJob Radar", charset="UTF-8"'); self.send_header('Cache-Control','no-store'); self.send_header('Content-Length','0'); self.end_headers(); return False
 def do_GET(self):
  if urlsplit(self.path).path=='/healthz': return self.send({'status':'ok'})
  if not self.valid_host(): return self.send({'error':'invalid host'},403)
  if not self.authenticated(): return
  path=urlsplit(self.path).path
  try:
   if path=='/api/state': self.send(api_state())
   elif path=='/api/token': self.send({'token':TOKEN})
   elif path=='/': self.send((ROOT/'web/index.html').read_bytes(),typ='text/html; charset=utf-8')
   elif path in ('/app.js','/style.css'): self.send((ROOT/'web'/path[1:]).read_bytes(),typ='application/javascript; charset=utf-8' if path.endswith('.js') else 'text/css; charset=utf-8')
   else: self.send({'error':'not found'},404)
  except Exception as e: LOG.exception('GET'); self.send({'error':str(e)},500)
 def do_POST(self):
  if not self.valid_host(): return self.send({'error':'invalid host'},403)
  if not self.authenticated(): return
  if not secrets.compare_digest(self.headers.get('X-Radar-Token',''),TOKEN): return self.send({'error':'invalid session token'},403)
  try:
   size=int(self.headers.get('Content-Length','0'))
   if size>50000: return self.send({'error':'request too large'},413)
   payload=json.loads(self.rfile.read(size) or b'{}'); path=urlsplit(self.path).path
   if path=='/api/scan': WAKE.set(); self.send({'accepted':True},202)
   elif path=='/api/mark':
    field=payload.get('field'); value=bool(payload.get('value'))
    if field not in ('bookmarked','applied'): return self.send({'error':'invalid field'},400)
    with db() as c: n=c.execute(f'UPDATE jobs SET {field}=? WHERE id=?',(int(value),payload.get('id'))).rowcount
    self.send({'ok':bool(n)},200 if n else 404)
   elif path=='/api/profile':
    p=profile()
    for key in ('priority_terms','exclude_terms'):
     if key in payload:
      val=payload[key]
      if not isinstance(val,list) or len(val)>100 or any(not isinstance(x,str) or len(x)>120 for x in val): return self.send({'error':'invalid terms'},400)
      p[key]=[x.strip() for x in val if x.strip()]
    for key in ('include_banking','include_defence','mac_notifications'):
     if key in payload: p[key]=bool(payload[key])
    tmp=DATA/'profile.tmp'; tmp.write_text(json.dumps(p,indent=2)); tmp.replace(DATA/'profile.json'); WAKE.set(); self.send({'ok':True})
   else: self.send({'error':'not found'},404)
  except Exception as e: LOG.exception('POST'); self.send({'error':str(e)},400)
 def log_message(self,*args): pass

def main():
 parser=argparse.ArgumentParser(); parser.add_argument('command',choices=['serve','scan','status'],nargs='?',default='serve'); parser.add_argument('--port',type=int,default=int(os.environ.get('PORT','8765'))); args=parser.parse_args()
 logging.basicConfig(level=logging.INFO,format='%(asctime)s %(levelname)s %(message)s'); init()
 import fcntl
 if args.command!='status':
  lock=(DATA/'service.lock').open('a')
  try: fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
  except BlockingIOError: sys.exit('Radar is already running. Use Scan now in the dashboard.')
 if args.command=='scan': scan(); return
 if args.command=='status': print(json.dumps(api_state(),ensure_ascii=False,indent=2)); return
 bind=os.environ.get('RADAR_BIND','127.0.0.1')
 if bind!='127.0.0.1' and (len(os.environ.get('RADAR_PASSWORD',''))<16 or not (os.environ.get('RADAR_ALLOWED_HOSTS') or os.environ.get('RAILWAY_PUBLIC_DOMAIN') or os.environ.get('RENDER_EXTERNAL_HOSTNAME'))): sys.exit('Public mode requires RADAR_PASSWORD (16+ characters) and an allowed domain')
 server=ThreadingHTTPServer((bind,args.port),Handler); thread=threading.Thread(target=schedule,daemon=True); thread.start()
 LOG.info('Dashboard listening on port %d',args.port)
 try: server.serve_forever()
 except KeyboardInterrupt: pass
 finally: STOP.set(); WAKE.set(); server.server_close()
if __name__=='__main__': main()
