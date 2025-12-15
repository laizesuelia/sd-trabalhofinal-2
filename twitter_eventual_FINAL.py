from fastapi import FastAPI
from pydantic import BaseModel
from typing import Optional, Dict
from collections import defaultdict
import threading
import time
import sys
import uvicorn
import requests
import uuid 

app = FastAPI()

# 
# Variáveis de Estado Global
# 
myProcessId = 0
timestamp = 0
posts_map: Dict[str, dict] = {} 
replies = defaultdict(list)
lock = threading.Lock()

# Endereços das Réplicas
processes = [
    "http://localhost:9100",
    "http://localhost:9101",
    "http://localhost:9102",
]

# Modelo de Evento (inclui Relógio de Lamport)
class Event(BaseModel):
    processId: int
    evtId: Optional[str] = None 
    parentEvtId: Optional[str] = None
    author: str
    text: str
    timestamp: Optional[int] = None

# 
# Funções de Comunicação
# 

def send_thread(url: str, payload: dict):
    """Worker para envio assíncrono. Simula atraso na Réplica 0."""
    try:
        if myProcessId == 0:
             time.sleep(2.0) # Atraso forçado
             
        requests.post(f"{url}/share", json=payload, timeout=3)
    except requests.exceptions.RequestException:
        pass

def async_send(payload: dict):
    """Dispara o evento para as outras réplicas."""
    for i, url_full in enumerate(processes):
        if i != myProcessId:
            threading.Thread(target=send_thread, args=(url_full, payload)).start()

def processMsg(msg: Event):
    """Aplica um evento ao estado local (Consistência Eventual)."""
    global timestamp
    
    # 1. ATUALIZAÇÃO DO RELÓGIO LÓGICO DE LAMPORT
    if msg.timestamp is not None:
         timestamp = max(timestamp, msg.timestamp)
    
    with lock:
        # 2. Verifica duplicidade
        if msg.evtId in posts_map or any(r.get('evtId') == msg.evtId for r in replies.get(msg.parentEvtId, [])):
            return

        # 3. Aplica o evento
        data = msg.model_dump()
        if msg.parentEvtId is None:
            posts_map[msg.evtId] = data
        else:
            replies[msg.parentEvtId].append(data)
            
    showFeed()

# 
# Funções de Apresentação e Debug
# 

def showFeed():
    """Exibe o feed e evidencia replies órfãs."""
    global posts_map, replies
    known_posts = set(posts_map.keys())
    
    print("\n" + "=" * 60)
    print(f"| Réplica {myProcessId} | Feed (Eventual) | Lamport TS: {timestamp}")
    print("=" * 60)
    
    sorted_posts = sorted(posts_map.values(), key=lambda x: x['timestamp'] or 0)
    for post in sorted_posts:
        post_id = post['evtId']
        print(f"\n[POST @{post['author']} - TS: {post['timestamp']}]: {post['text']} (ID: {post_id[:4]}...)")
        
        for reply in sorted(replies.get(post_id, []), key=lambda x: x['timestamp'] or 0):
            print(f"  -> REPLY: @{reply['author']} - '{reply['text']}' (ID: {reply['evtId'][:4]}...)")

    # Replies Órfãs (Evidência de Divergência)
    found_orphan = False
    for parent_id, reply_list in replies.items():
        if parent_id not in known_posts:
            found_orphan = True
            print("-" * 60)
            print(f"  --- ⚠️ REPLIES ÓRFÃS (Post Pai {parent_id[:4]}... DESCONHECIDO) ⚠️ ---")
            for reply in reply_list:
                 print(f"  -> ORPHAN: @{reply['author']} - '{reply['text']}' (ID: {reply['evtId'][:4]}...)")
            
    if not found_orphan and not posts_map:
         print("| O feed está vazio.")
         
    print("-" * 60)

# 
# Endpoints HTTP (FastAPI)
# 

@app.post("/post")
def post_event(msg: Event):
    """Cria e compartilha um novo evento localmente."""
    global timestamp
    
    if msg.processId == myProcessId:
        with lock:
            # Lamport: O autor incrementa ANTES de enviar/processar
            timestamp += 1 
            msg.timestamp = timestamp
        
        # Gera o ID
        msg.evtId = str(uuid.uuid4()) 
        
    processMsg(msg)
    async_send(msg.model_dump())
    
    return {"status": "ok", "evtId": msg.evtId, "timestamp": msg.timestamp}


@app.post("/share")
def share_event(msg: Event):
    """Recebe eventos de outras réplicas."""
    # processMsg vai atualizar o Lamport e aplicar o evento
    processMsg(msg)
    return {"status": "received"}

# 
# Inicialização do Nó
# 

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Uso: python twitter_eventual_FINAL.py <processId>")
        sys.exit(1)
        
    try:
        myProcessId = int(sys.argv[1])
        if myProcessId < 0 or myProcessId >= len(processes):
            raise ValueError("ID de processo fora do range.")
            
        url = processes[myProcessId].replace("http://", "")
        host, port = url.split(":")
        
        print(f"Iniciando Réplica {myProcessId} em http://{host}:{port}")
        showFeed()
        
        uvicorn.run(app, host=host, port=int(port), log_level="error")
        
    except (ValueError, IndexError):
        print("ID de processo inválido ou não fornecido.", file=sys.stderr)
        sys.exit(1)