from fastapi import FastAPI, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from pydantic import BaseModel
from pathlib import Path
from urllib.parse import urlparse
from concurrent.futures import ThreadPoolExecutor
import yt_dlp, uuid, threading, shutil, time
from fastapi import Request as HTTPRequest
from fastapi.responses import JSONResponse
from collections import defaultdict, deque
BASE=Path(__file__).resolve().parent
OUT=BASE/'downloads'; OUT.mkdir(exist_ok=True)
app=FastAPI(docs_url=None, redoc_url=None, openapi_url=None); jobs={}; pool=ThreadPoolExecutor(max_workers=1); lock=threading.Lock()
class Request(BaseModel):
    url:str
    format:str='mp4'
    quality:str='720'
def validate(r):
    if len(r.url)>2048: raise HTTPException(400,'URL too long')
    try:
        p=urlparse(r.url); h=p.hostname or ''; port=p.port
    except ValueError: raise HTTPException(400,'Invalid URL')
    if port not in (None,443): raise HTTPException(400,'Invalid port')
    if p.scheme!='https' or p.username or p.password or not any(h==d or h.endswith('.'+d) for d in ('youtube.com','youtu.be','facebook.com','fb.watch','instagram.com','tiktok.com')): raise HTTPException(400,'Unsupported HTTPS URL')
    if r.format not in ('mp4','mp3') or r.quality not in ('360','720','1080','best'): raise HTTPException(400,'Invalid options')
def options(): return {'noplaylist':True,'quiet':True,'socket_timeout':15,'extractor_args':{},'allowed_extractors':['youtube.*','facebook.*','instagram.*','tiktok.*'],'max_downloads':1,'retries':2,'max_filesize':100*1024*1024}
@app.post('/api/analyze')
def analyze(r:Request):
    validate(r)
    if not analyze_gate.acquire(blocking=False): raise HTTPException(429,'Analyzer busy')
    try:
        with yt_dlp.YoutubeDL(options()) as y: i=y.extract_info(r.url,download=False)
        return {'title':i.get('title','Video'),'duration':i.get('duration')}
    except Exception: raise HTTPException(400,'Video unavailable or unsupported')
    finally: analyze_gate.release()
def run(j,r):
    folder=OUT/j; folder.mkdir()
    deadline=time.monotonic()+300
    def hook(d):
        if time.monotonic()>deadline or d.get('downloaded_bytes',0)>100*1024*1024: raise RuntimeError('Download limit reached')
        total=d.get('total_bytes') or d.get('total_bytes_estimate') or 0
        jobs[j].update(state='Processing' if d['status']=='finished' else 'Downloading',progress=round(100*d.get('downloaded_bytes',0)/total,1) if total else 0,speed=d.get('speed') or 0,eta=d.get('eta'))
    try:
        o=options(); o.update(outtmpl=str(folder/'media.%(ext)s'),progress_hooks=[hook],restrictfilenames=True)
        if r.format=='mp3': o.update(format='bestaudio/best',postprocessors=[{'key':'FFmpegExtractAudio','preferredcodec':'mp3','preferredquality':'192'}])
        else:
            cap='' if r.quality=='best' else '[height<='+r.quality+']'
            o.update(format=f'bestvideo{cap}[ext=mp4]+bestaudio[ext=m4a]/best{cap}[ext=mp4]',merge_output_format='mp4')
        with yt_dlp.YoutubeDL(o) as y: info=y.extract_info(r.url,download=True)
        f=next(folder.glob('media.'+r.format));
        if f.stat().st_size>100*1024*1024: raise RuntimeError('File too large')
        jobs[j].update(state='Completed',progress=100,title=info.get('title','Video'),file=str(f),speed=0)
    except Exception: jobs[j].update(state='Failed',error='Download failed or limit reached',speed=0); shutil.rmtree(folder,ignore_errors=True)
    finally: jobs[j]['finished']=time.time()
@app.post('/api/jobs')
def start(r:Request):
    validate(r)
    if not shutil.which('ffmpeg'): raise HTTPException(503,'Install FFmpeg and add it to PATH first')
    with lock:
        if sum(v['state'] not in ('Completed','Failed') for v in jobs.values())>=5: raise HTTPException(429,'Queue full')
        if len(jobs)>=200 or shutil.disk_usage(OUT).free<2*1024**3: raise HTTPException(429,'Server capacity reached')
        j=uuid.uuid4().hex; jobs[j]={'id':j,'state':'Queued','progress':0,'title':r.url,'speed':0}; pool.submit(run,j,r)
    return {'id':j}
@app.get('/api/jobs/{j}')
def status(j:str):
    if j not in jobs: raise HTTPException(404,'Job not found')
    return {k:v for k,v in jobs[j].items() if k not in ('file','finished')}
@app.get('/api/jobs/{j}/file')
def download(j:str):
    a=jobs.get(j,{})
    if a.get('state')!='Completed': raise HTTPException(404,'Not ready')
    return FileResponse(a['file'],filename='VideoDL-'+Path(a['file']).name)
analyze_gate=threading.BoundedSemaphore(2)
requests=defaultdict(deque)
@app.middleware('http')
async def limits(request: HTTPRequest, call_next):
    if request.url.path.startswith('/api/'):
        if request.method=='POST':
            if request.headers.get('origin') not in (None, 'https://'+request.headers.get('host',''), 'http://'+request.headers.get('host','')):
                return JSONResponse({'detail':'Invalid origin'},403)
            now=time.monotonic(); ip=request.client.host
            for key in list(requests):
                if not requests[key] or now-requests[key][-1]>60: del requests[key]
            if ip not in requests and len(requests)>=2000: return JSONResponse({'detail':'Server busy'},429)
            q=requests[ip]
            while q and now-q[0]>60: q.popleft()
            if len(q)>=6: return JSONResponse({'detail':'Try again in a minute'},429)
            q.append(now)
            if len(await request.body())>8192: return JSONResponse({'detail':'Request too large'},413)
        response=await call_next(request); response.headers['Cache-Control']='no-store'; return response
    return await call_next(request)
def cleanup():
    while True:
        with lock:
            for j,v in list(jobs.items()):
                if v.get('finished',time.time())<time.time()-3600:
                    shutil.rmtree(OUT/j,ignore_errors=True); jobs.pop(j,None)
        time.sleep(60)
@app.on_event('startup')
def startup():
    for folder in OUT.iterdir():
        if folder.is_dir(): shutil.rmtree(folder,ignore_errors=True)
    threading.Thread(target=cleanup,daemon=True).start()

app.mount('/',StaticFiles(directory=BASE/'static',html=True),name='static')
