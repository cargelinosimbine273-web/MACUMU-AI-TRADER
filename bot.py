import os,json,logging,urllib.request
from flask import Flask,request,jsonify
from websocket import create_connection
app=Flask(__name__)
logging.basicConfig(level=logging.INFO)
TOKEN=os.getenv("TELEGRAM_BOT_TOKEN","").strip()
SECRET=os.getenv("TELEGRAM_WEBHOOK_SECRET","").strip()
PUBLIC=os.getenv("RENDER_EXTERNAL_URL","").strip()
WS="wss://api.derivws.com/trading/v1/options/ws/public"

def tg(method,data=None):
    req=urllib.request.Request(f"https://api.telegram.org/bot{TOKEN}/{method}",data=json.dumps(data or {}).encode(),headers={"Content-Type":"application/json"})
    with urllib.request.urlopen(req,timeout=25) as r: out=json.loads(r.read().decode())
    if not out.get("ok"): raise RuntimeError(str(out))
    return out
def send(cid,msg): tg("sendMessage",{"chat_id":cid,"text":msg})
def deriv(data):
    w=create_connection(WS,timeout=20)
    try:
        w.send(json.dumps(data))
        while True:
            x=json.loads(w.recv())
            if x.get("error"): raise RuntimeError(x["error"].get("message","Erro Deriv"))
            if x.get("req_id")==data.get("req_id"): return x
    finally: w.close()
def symbols():
    rows=deriv({"active_symbols":"brief","req_id":1}).get("active_symbols",[])
    return [(x.get("symbol"),x.get("display_name","")) for x in rows if "synthetic" in str(x.get("market","")+x.get("submarket","")).lower() or any(k in str(x.get("display_name","")).lower() for k in ("volatility","boom","crash","step","jump"))]
def ema(v,p):
    a=2/(p+1); z=sum(v[:p])/p
    for n in v[p:]: z=a*n+(1-a)*z
    return z
def rsi(v,p=14):
    d=[v[i]-v[i-1] for i in range(1,len(v))]
    g=sum(max(x,0) for x in d[-p:])/p; l=sum(max(-x,0) for x in d[-p:])/p
    return 100 if l==0 else 100-100/(1+g/l)
def analyse(sym,tf):
    gran={"M1":60,"M5":300,"M15":900,"M30":1800,"H1":3600}[tf]
    cs=deriv({"ticks_history":sym,"count":120,"end":"latest","style":"candles","granularity":gran,"req_id":2}).get("candles",[])
    v=[float(c["close"]) for c in cs if "close" in c]
    if len(v)<40: return "WAIT","Histórico insuficiente."
    e9,e21,r=ema(v,9),ema(v,21),rsi(v); delta=(e9-e21)/e21*100 if e21 else 0
    if delta>.025 and 52<=r<=68: return "RISE",f"EMA 9 acima da EMA 21; RSI {r:.1f}."
    if delta<-.025 and 32<=r<=48: return "FALL",f"EMA 9 abaixo da EMA 21; RSI {r:.1f}."
    return "WAIT",f"Sem confluência. Diferença EMA {delta:.3f}%; RSI {r:.1f}."
def handle(m):
    cid=m.get("chat",{}).get("id"); t=(m.get("text") or "").strip()
    if not cid or not t:return
    c=t.split()[0].lower()
    if c=="/start": send(cid,"🤖 MACUMU AI TRADER\n\n/start — iniciar\n/help — ajuda\n/markets — índices sintéticos\n/signals SYMBOL M1 — análise\n\nSinais experimentais. Teste em demo.")
    elif c=="/help": send(cid,"Use /markets e depois /signals SYMBOL M1. Temporalidades: M1, M5, M15, M30, H1. WAIT = não operar.")
    elif c=="/markets":
        try:
            a=symbols(); send(cid,"Índices sintéticos detectados:\n\n"+("\n".join(f"{n} — {s}" for s,n in a[:60]) if a else "Nenhum símbolo identificado."))
        except Exception as e: send(cid,"Erro Deriv: "+str(e))
    elif c=="/signals":
        p=t.split()
        if len(p)!=3 or p[2].upper() not in ("M1","M5","M15","M30","H1"): send(cid,"Formato: /signals 1HZ100V M1"); return
        try:
            sig,why=analyse(p[1],p[2].upper()); send(cid,f"MACUMU AI TRADER\nMercado: {p[1]}\nTempo: {p[2].upper()}\nDecisão: {sig}\n\n{why}\n\nAnálise experimental, sem garantia de lucro. Teste em demo.")
        except Exception as e: send(cid,"Falha na análise: "+str(e))
    else: send(cid,"Comando desconhecido. Envie /help.")
@app.get("/")
def home(): return jsonify(service="MACUMU AI TRADER",status="online")
@app.get("/health")
def health(): return jsonify(status="ok")
@app.post("/telegram-webhook")
def webhook():
    if SECRET and request.headers.get("X-Telegram-Bot-Api-Secret-Token","")!=SECRET:return "forbidden",403
    u=request.get_json(silent=True) or {}; m=u.get("message") or u.get("edited_message")
    if m:
        try: handle(m)
        except Exception: logging.exception("Erro ao processar actualização")
    return jsonify(ok=True)
def register():
    if TOKEN and PUBLIC:
        try:
            p={"url":PUBLIC.rstrip("/")+"/telegram-webhook"}
            if SECRET:p["secret_token"]=SECRET
            tg("setWebhook",p); logging.info("Webhook registado.")
        except Exception: logging.exception("Falha ao registar webhook")
register()
