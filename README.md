# Go Ingestion Worker

Worker de ingestão paralela em Go com circuit breaker e distributed lock.

O projeto demonstra como estruturar um serviço de ingestão de dados que precisa escalar horizontalmente sem processar a mesma fonte duas vezes, sobreviver a falhas de APIs externas e usar os recursos de concorrência do Go de forma idiomática.

---

## O que é

Um worker que:

1. Recebe jobs de ingestão via canal interno (WorkerPool)
2. Adquire um lock distribuído no Redis antes de processar cada job
3. Busca dados paginados de uma API REST via circuit breaker
4. Converte o resultado para Apache Parquet usando Arrow

A estrutura é intencionalmente genérica. A ideia é que qualquer nova fonte de dados implemente a interface `Job` e seja submetida ao pool.

---

## Como rodar

Você precisa de Go 1.22+ e um Redis rodando localmente.

```bash
# Subir Redis
docker run -d -p 6379:6379 redis:7-alpine

# Configurar e rodar
export API_BASE_URL=http://localhost:8080
export SOURCE_NAME=vendas
export OUTPUT_DIR=./output

go run ./cmd/worker
```

---

## Variáveis de ambiente

| Variável | Padrão | Descrição |
|----------|--------|-----------|
| `WORKER_COUNT` | `4` | Número de goroutines no pool |
| `API_BASE_URL` | obrigatório | URL base da API de origem |
| `REDIS_ADDR` | `localhost:6379` | Endereço do Redis |
| `OUTPUT_DIR` | `./output` | Diretório de saída dos arquivos Parquet |
| `SOURCE_NAME` | obrigatório | Nome da fonte (usado no nome do arquivo) |

---

## Arquitetura

```
cmd/worker/main.go
    ├── worker.Pool          — distribui jobs entre goroutines
    ├── circuit.Breaker      — protege chamadas à API externa
    ├── lock.RedisLock       — garante processamento único por fonte/data
    ├── fetcher.HTTPFetcher  — busca dados paginados da API
    └── writer.ParquetWriter — converte e salva como .parquet
```

---

## Padrões usados

**WorkerPool**: um canal de jobs alimentado pelo caller e consumido por N goroutines. O graceful shutdown fecha o canal e espera todas terminarem via `sync.WaitGroup`. Não usa bibliotecas externas de concorrência, só primitivas da stdlib.

**Circuit Breaker**: depois de N falhas consecutivas, o breaker abre e rejeita novas chamadas imediatamente com `ErrCircuitOpen`. Após um timeout, vai para `HalfOpen` e permite uma tentativa. Se passar, fecha de novo.

**Distributed Lock**: `SET key value NX EX ttl` no Redis. O valor é um UUID gerado no momento da aquisição. A liberação usa um script Lua atômico que só deleta se o valor atual for o mesmo, evitando apagar o lock de outro processo que assumiu o key após expiração.
