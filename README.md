# ATIVIDADE 2: Implementação de Consistência em Sistemas Distribuídos

Este repositório contém a implementação de um sistema de Feed de Notícias (simulando um Twitter simplificado) que demonstra duas estratégias de consistência: **Eventual** (utilizando Relógio de Lamport) e **Causal** (utilizando Relógio Vetorial).

O objetivo é evidenciar como a consistência causal resolve o problema de **violações de ordem lógica** (causalidade) que ocorrem na consistência eventual sob condições de atraso de rede.

## Tecnologias Utilizadas

* **Linguagem:** Python
* **Servidor:** FastAPI (via uvicorn)
* **Comunicação:** HTTP (simulada via `requests`)
* **Ambiente de Execução:** PowerShell (Windows)

## Estrutura do Projeto

* `twitter_eventual_FINAL.py`: Implementação da Consistência Eventual.
* `twitter_causal_FINAL.py`: Implementação da Consistência Causal.

---

## 1. Consistência Eventual (Problema da Divergência)

O modelo eventual utiliza o **Relógio Lógico de Lamport** para ordenação. Sob condições de atraso de rede, ele permite a entrega de mensagens em ordem não-causal, resultando em divergência temporária.

### Prova da Falha Causal (Reply Órfão)

**Cenário Simulado:**

1.  **POST Lento (P1):** É criado na Réplica 0 (R0), com atraso programado de 2 segundos na replicação.
2.  **REPLY Rápido (R2):** É criado na Réplica 1 (R1) e referencia o P1.

**Resultado Esperado:**

Na Réplica R0, o R2 chega antes do P1. O sistema Eventual **processa o R2**, resultando na exibição de uma **`REPLY ÓRFÃ`** no feed. Isso demonstra uma quebra na ordem lógica perceptível pelo usuário .

## 2. Consistência Causal (Solução com Relógio Vetorial)

O modelo causal utiliza o **Relógio Vetorial (Vector Clock)** para rastrear dependências. Antes de entregar qualquer mensagem, o sistema verifica se a condição de causalidade foi atendida.

### Prova da Correção (Buffer de Mensagens)

**Cenário Simulado:** Os mesmos Post Lento (P1) e Reply Rápido (R2) são executados.

**Resultado Esperado:**

1.  O Reply R2 chega na R0 antes do P1.
2.  A função `deliver_event` compara o Relógio Vetorial (VC) do R2 com o VC local da R0 e **detecta a violação de causalidade** .
3.  O sistema **não entrega** a mensagem e a coloca no **`pending_buffer`**.
4.  O console exibe: `EVENTO BUFFERIZADO`.
5.  Quando o Post P1 finalmente chega, ele atualiza o VC da R0, e o R2 é liberado do buffer e exibido na ordem correta, **evitando a divergência visível**.

---
