# ia-extract-pp-seguros

Extração automatizada de dados estruturados de **propostas de seguro** (PDF) usando o modelo **Google Gemini**, empacotada como uma **Google Cloud Function / Cloud Run** de entrada HTTP.

O serviço recebe um PDF (codificado em Base64), envia o documento ao Gemini com prompts de extração pré-definidos e retorna um JSON com os campos do segurado (nome, CPF, veículo, vigência, valor, etc.).

> ⚠️ **Aviso de dados pessoais (LGPD / PII):** este pipeline processa PII de clientes (CPF, nome, telefone, dados do seguro). Trate entradas, saídas e logs como confidenciais e mantenha o processamento apenas em ambientes autorizados. Veja [Segurança e Compliance](#segurança-e-compliance).

---

## Arquitetura

```
┌──────────────────────┐        HTTP POST (JSON)         ┌───────────────────────────┐
│  Cliente              │  { pdf: base64, file_name }     │  Cloud Run / Cloud Function│
│  extract-pp-seguros.py│ ──────────────────────────────▶│  main.py :: run_pipeline   │
│  (gera ID Token)      │      Bearer <ID Token>          │                            │
└──────────────────────┘                                 │  1. decode base64          │
                                                          │  2. monta payload + prompts│
        ▲                                                 │  3. chama Gemini           │
        │             JSON estruturado (200)              │  4. valida/parseia JSON    │
        └─────────────────────────────────────────────────┤                            │
                                                          └────────────┬───────────────┘
                                                                       │
                                                                       ▼
                                                         ┌──────────────────────────┐
                                                         │  Google Gemini API        │
                                                         │  (google-genai SDK)       │
                                                         └──────────────────────────┘
```

---

## Estrutura do repositório

| Arquivo | Descrição |
|---|---|
| [main.py](main.py) | Servidor / entry point da Cloud Function (`run_pipeline`). Contém a classe `GeminiDataExtractor` que chama o Gemini e o handler HTTP. |
| [extract-pp-seguros.py](extract-pp-seguros.py) | Cliente de teste local. Gera um ID Token via service account, codifica o PDF em Base64 e chama o endpoint no Cloud Run. |
| [system_prompt.txt](system_prompt.txt) | *System prompt* — define o papel do assistente (extração de dados de propostas de seguro). |
| [prompt.txt](prompt.txt) | *User prompt* — lista os campos a extrair, regras de formatação e exemplo de saída JSON. |
| [requirements.txt](requirements.txt) | Dependências Python. |
| `Proposta de Seguro.pdf` | PDF de exemplo/entrada. **Contém PII — ver aviso abaixo.** |
| [.gitignore](.gitignore) | Padrão Python. |

---

## Como funciona

### Servidor — `main.py`

- **`GeminiDataExtractor`**
  - No `__init__`, carrega a variável de ambiente `GOOGLE_CLOUD_API_KEY` (via `.env` com `python-dotenv`) e instancia o `genai.Client`.
  - `read_text_file(path)` — lê os arquivos de prompt do disco.
  - `process_pdf(...)` — monta a `GenerateContentConfig` (temperatura, `response_mime_type=application/json`, `safety_settings` desligadas, `response_schema` opcional) e chama `client.models.generate_content` enviando o **texto do prompt** + os **bytes do PDF** (`mime_type="application/pdf"`). Retorna o texto da resposta ou `None` em erro.
- **Inicialização (cold start):** os prompts `system_prompt.txt` e `prompt.txt` são lidos uma vez e mantidos em cache em memória (`SYSTEM_PROMPT_CACHE`, `USER_PROMPT_CACHE`).
- **`run_pipeline(request)`** — entry point HTTP:
  1. Lê o corpo JSON e valida o campo obrigatório `pdf`.
  2. Aplica defaults aos parâmetros opcionais.
  3. Verifica se os prompts estão em cache (fail-safe).
  4. Faz `base64.b64decode` do PDF.
  5. Chama `process_pdf`.
  6. Faz `json.loads` da resposta do modelo e retorna o JSON final.

### Cliente — `extract-pp-seguros.py`

1. Gera um **Google ID Token** a partir de um arquivo de service account (`chave.json`) com `target_audience` = URL do serviço.
2. Lê o PDF local e codifica em Base64.
3. Faz `POST` para a URL do Cloud Run com header `Authorization: Bearer <token>`.
4. Imprime o JSON retornado (ou o erro).

---

## Contrato da API

### Request — `POST /`

Header: `Authorization: Bearer <Google ID Token>`

```json
{
  "pdf": "<PDF em base64>",          // obrigatório
  "file_name": "Proposta.pdf",       // opcional (default: "unknown_document.pdf") — usado em logs
  "model_name": "gemini-2.5-flash",  // opcional (default: "gemini-2.5-flash")
  "temperature": 0.1,                 // opcional (default: 0.1)
  "top_k": 40,                        // opcional (default: 40)
  "output_schema": { }                // opcional — JSON schema de resposta do Gemini
}
```

### Response — `200 OK`

Campos extraídos (definidos em [prompt.txt](prompt.txt)):

```json
{
  "nome_segurado": "JOÃO DA SILVA",
  "cpf": "12345678901",
  "telefone": "11988887777",
  "seguradora": "Porto Seguro",
  "valor_seguro": 1550.50,
  "data_vigencia_inicio": "2024-01-10",
  "data_vigencia_fim": "2025-01-10",
  "placa_carro": "ABC1D23",
  "modelo_carro": "Toyota Corolla"
}
```

Campos não encontrados retornam `null`.

### Erros

| Status | Situação |
|---|---|
| `400` | Campo `pdf` ausente. |
| `500` | Prompts não carregados, falha no LLM, JSON inválido retornado pelo modelo, ou erro interno. |

---

## Configuração

### Variáveis de ambiente

| Variável | Descrição |
|---|---|
| `GOOGLE_CLOUD_API_KEY` | API key do Google Gemini. **Obrigatória** — o serviço não sobe sem ela. |

Pode ser fornecida via arquivo `.env` (não versionado) ou variável de ambiente do runtime.

### Dependências

`requirements.txt`:

```
google-genai      # SDK do Gemini (servidor)
python-dotenv     # carga de .env (servidor)
requests          # cliente HTTP (extract-pp-seguros.py)
google-auth       # geração de ID Token via service account (cliente)
```

> `logging` é módulo da stdlib (não precisa ser instalado) e `pandas` não é usado no código — por isso não constam mais das dependências.

---

## Executando localmente

### 1. Instalar dependências

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
pip install python-dotenv requests google-auth   # deps ausentes no requirements
```

### 2. Rodar o servidor com Functions Framework

O `main.py` segue o contrato do [Functions Framework](https://cloud.google.com/functions/docs/functions-framework) (recebe um `request` estilo Flask):

```bash
pip install functions-framework
export GOOGLE_CLOUD_API_KEY="<sua-chave-gemini>"
functions-framework --target run_pipeline --port 8080
```

### 3. Chamar o serviço

Ajuste as constantes no topo de [extract-pp-seguros.py](extract-pp-seguros.py):

```python
URL      = "https://ia-extract-pp-seguros-....run.app"  # ou http://localhost:8080
KEY_FILE = "chave.json"        # service account (NÃO versionar)
PDF_FILE = "Proposta de Seguro.pdf"
```

```bash
python extract-pp-seguros.py
```

> Para testes locais sem autenticação (servidor em `localhost`), remova o header `Authorization` ou desabilite a exigência de ID Token, já que o token é destinado ao Cloud Run.

---

## Deploy

O serviço está publicado como Cloud Run (região `europe-west1`, conforme a URL em `extract-pp-seguros.py`) e exige autenticação IAM (Google ID Token).

Exemplo de deploy como Cloud Function (2ª geração):

```bash
gcloud functions deploy ia-extract-pp-seguros \
  --gen2 \
  --runtime=python312 \
  --region=europe-west1 \
  --source=. \
  --entry-point=run_pipeline \
  --trigger-http \
  --no-allow-unauthenticated \
  --set-env-vars GOOGLE_CLOUD_API_KEY=<sua-chave>
```

A invocação exige a role `roles/run.invoker` (ou `roles/cloudfunctions.invoker`) para a service account chamadora.

---

## Segurança e Compliance

- **PII / LGPD:** o repositório inclui `Proposta de Seguro.pdf`, que aparenta conter dados pessoais reais (CPF, nome, telefone). **Recomenda-se removê-lo do controle de versão** e usar apenas amostras anonimizadas. Dados de clientes devem permanecer em ambientes autorizados; não exportar para fora deles.
- **Credenciais:** o cliente referencia `chave.json` (service account key). **Nunca versionar** chaves ou a `GOOGLE_CLOUD_API_KEY`. Adicione `chave.json`, `.env` e `*.pdf` sensíveis ao `.gitignore`. Se qualquer credencial já tiver sido commitada, faça a **rotação imediata**.
- **`safety_settings` desligadas:** `process_pdf` define todas as categorias de segurança do Gemini como `OFF`. Avaliar se é adequado ao contexto e à política de uso de IA aplicável.
- **Logs:** os logs registram `file_name` e status, mas evite logar conteúdo extraído (PII) em ambientes de produção.

---

## Roadmap / melhorias sugeridas

- Definir e enviar um `output_schema` fixo para forçar o formato de saída via `response_schema` do Gemini.
- Remover o PDF com PII do repositório (`git rm --cached "Proposta de Seguro.pdf"`) — o `.gitignore` já bloqueia novos `*.pdf`.
- Adicionar testes automatizados e validação de schema da resposta.
