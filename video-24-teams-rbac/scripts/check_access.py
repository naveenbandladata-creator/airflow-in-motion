import json,urllib.request,sys
B='http://localhost:8080'
def token(u,p):
    r=urllib.request.Request(B+'/auth/token',data=json.dumps({'username':u,'password':p}).encode(),headers={'Content-Type':'application/json'},method='POST')
    return json.load(urllib.request.urlopen(r))['access_token']
def call(t,m,path,body=None):
    r=urllib.request.Request(B+path,data=json.dumps(body).encode() if body is not None else None,headers={'Authorization':'Bearer '+t,'Content-Type':'application/json'},method=m)
    try: return 200, json.load(urllib.request.urlopen(r))
    except urllib.error.HTTPError as e: return e.code, e.read()[:200].decode()
tag=sys.argv[1]
for u,p in [('asha','asha-demo-pass'),('ravi','ravi-demo-pass')]:
    t=token(u,p)
    code,d=call(t,'GET','/api/v2/dags?limit=200')
    print(u,'list',code, (d['total_entries'], [x['dag_id'] for x in d['dags']][:5]) if code==200 else d)
    for dag in ['ipl_top_bowlers','ipl_season_report']:
        code,d=call(t,'POST',f'/api/v2/dags/{dag}/dagRuns',{'logical_date':None,'dag_run_id':f'{tag}_{u}','conf':{'season':'2025'}})
        print(u,'trigger',dag,code, d if code!=200 else d['state'])
