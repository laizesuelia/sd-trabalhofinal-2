from fastapi import FastAPI
from pydantic import BaseModel
from typing import Optional, Dict, List
from collections import defaultdict
import threading
import time
import sys
import uvicorn
import requests
import uuid
from copy import deepcopy

app = FastAPI()

# 
# Variáveis de Estado Global
# 
myProcessId = 0
posts_map: Dict[str, dict] = {} 
replies = defaultdict(list)
lock = threading.Lock()

# Relógio Vetorial e Buffer (Mecanismos Causalidade)
vector_clock: List[int] = [] 
pending_buffer: List['Event'] = []
num_processes = 3 

# Endereços das Réplicas
processes = [
    "http://localhost:9100",
    "http://localhost:9101",
    "http://localhost:9102",
]

# Modelo de Evento (inclui Relógio Vetorial)
class Event(BaseModel):
    processId: int
    evtId: Optional[str] = None
    parentEvtId: Optional[str] = None
    author: str
    text: str
    vectorClock: Optional[List[int]] = None 

# 
# Funções de Comunicação
# 

def send_thread(url: str, payload: dict):
    """Worker para envio assíncrono. Simula atraso na Réplica 0."""
    try:
        if myProcessId == 0:
             time.sleep(2.0)
             
        requests.post(f"{url}/share", json=payload, timeout=3)
    except requests.exceptions.RequestException:
        pass

def async_send(payload: dict):
    """Dispara o evento para as outras réplicas."""
    for i, url_full in enumerate(processes):
        if i != myProcessId:
            threading.Thread(target=send_thread, args=(url_full, payload)).start()

# 
# Lógica de Entrega Causal
# 

def can_deliver(msg: Event) -> bool:
    """Verifica a condição de entrega causal para a mensagem."""
    global vector_clock
    
    j = msg.processId
    msg_vc = msg.vectorClock
    
    if msg_vc is None: return False
        
    # Condição 1: Dependência do Autor (Pj)
    condition_1 = (msg_vc[j] == vector_clock[j] + 1)
    
    # Condição 2: Outras Dependências (Pk, k != j)
    condition_2 = all(
        msg_vc[k] <= vector_clock[k]
        for k in range(num_processes) if k != j
    )
    
    return condition_1 and condition_2

def processMsg(msg: Event):
    """Aplica o evento ao estado local (chamado após entrega ser validada)."""
    with lock:
        if msg.evtId in posts_map or any(r.get('evtId') == msg.evtId for r in replies.get(msg.parentEvtId, [])):
            return

        data = msg.model_dump()
        if msg.parentEvtId is None:
            posts_map[msg.evtId] = data
        else:
            replies[msg.parentEvtId].append(data)
            
    showFeed()


def check_buffer():
    """Tenta entregar mensagens pendentes no buffer."""
    global pending_buffer
    delivered_in_this_round = []
    
    for msg in list(pending_buffer): 
        if can_deliver(msg):
            delivered_in_this_round.append(msg)
            
    for msg in delivered_in_this_round:
        pending_buffer.remove(msg)
        deliver_event(msg) # Chamada recursiva


def deliver_event(msg: Event):
    """Checa causalidade, entrega imediatamente ou coloca no buffer."""
    global vector_clock, pending_buffer
    
    with lock:
        if msg.evtId in posts_map or any(r.get('evtId') == msg.evtId for r in replies.get(msg.parentEvtId, [])):
            return

        if can_deliver(msg):
            processMsg(msg) 
            vector_clock[msg.processId] += 1 
            check_buffer()
            
        else:
            if msg not in pending_buffer:
                pending_buffer.append(msg)
                
            print(f"\n🚨 EVENTO BUFFERIZADO (ID: {msg.evtId[:4]}...). VC Local: {vector_clock}")
            print(f"   VC do Evento ({msg.author}): {msg.vectorClock}")


# 
# Funções de Apresentação e Debug
# 

def showFeed():
    """Exibe o feed e o status do buffer."""
    global posts_map, replies
    
    print("\n" + "=" * 60)
    print(f"| Réplica {myProcessId} | Feed (CAUSAL) | VC: {vector_clock}")
    print("=" * 60)
    
    sorted_posts = sorted(posts_map.values(), key=lambda x: x['evtId'])
    for post in sorted_posts:
        post_id = post['evtId']
        vc_str = str(post.get('vectorClock', 'N/A'))
        print(f"\n[POST @{post['author']} - VC: {vc_str}]: {post['text']} (ID: {post_id[:4]}...)")
        
        for reply in replies.get(post_id, []):
            reply_vc_str = str(reply.get('vectorClock', 'N/A'))
            print(f"  -> REPLY: @{reply['author']} - '{reply['text']}' (VC: {reply_vc_str})")

    if pending_buffer:
         print("-" * 60)
         print(f"⚠️ BUFFER: {len(pending_buffer)} evento(s) pendente(s).")
         print("-" * 60)
    
    if not posts_map and not pending_buffer:
         print("| O feed está vazio.")
         
    print("-" * 60)

# 
# Endpoints HTTP (FastAPI)
# 

@app.post("/post")
def post_event(msg: Event):
    """Cria e compartilha um novo evento localmente."""
    global vector_clock
    
    if msg.processId == myProcessId:
        with lock:
            # 1. Incrementa a componente local do Relógio Vetorial
            vector_clock[myProcessId] += 1 
            
            # 2. Atribui uma CÓPIA do vetor local ao evento
            msg.vectorClock = deepcopy(vector_clock) 
            
        # 3. Gera um ID único
        msg.evtId = str(uuid.uuid4())
        
    deliver_event(msg)
    async_send(msg.model_dump())
    
    return {"status": "ok", "evtId": msg.evtId, "vectorClock": msg.vectorClock}

@app.post("/share")
def share_event(msg: Event):
    """Recebe eventos de outras réplicas. Inicia a checagem de causalidade."""
    deliver_event(msg)
    return {"status": "received"}

# 
# Inicialização do Nó
# 

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Uso: python twitter_causal_FINAL.py <processId>")
        sys.exit(1)
        
    try:
        myProcessId = int(sys.argv[1])
        num_processes = len(processes)
        
        if myProcessId < 0 or myProcessId >= num_processes:
            raise ValueError("ID de processo fora do range.")
            
        vector_clock = [0] * num_processes
        
        url = processes[myProcessId].replace("http://", "")
        host, port = url.split(":")
        
        print(f"Iniciando Réplica {myProcessId} em http://{host}:{port} | VC Inicial: {vector_clock}")
        showFeed()
        
        uvicorn.run(app, host=host, port=int(port), log_level="error")
        
    except (ValueError, IndexError):
        print("ID de processo inválido ou não fornecido.", file=sys.stderr)
        sys.exit(1)