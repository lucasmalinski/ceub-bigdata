# Pipeline Lakehouse CVM — Carteiras de Fundos de Investimento

[![Status do Dashboard](https://img.shields.io/website?url=https%3A%2F%2Fcvm-streamlit.purplewave-83864550.centralus.azurecontainerapps.io%2F_stcore%2Fhealth&label=dashboard&up_message=online&down_message=offline&up_color=16A34A&style=flat-square)](https://fundos.lucasmalinski.dev)

Pipeline automatizado de engenharia de dados para coletar, enriquecer, processar e disponibilizar carteiras de fundos de investimento da **CVM** (*CDA — Bloco 4* + *Cadastro CVM*), usando arquitetura **Medalhão (Bronze, Silver e Gold)** com **MinIO + Delta Lake**, **Kafka**, **Spark**, **MongoDB**, **Airflow**, **Grafana** e **Streamlit**.

---

## 1. Problema

A CVM publica mensalmente os dados abertos de composição de carteiras dos fundos brasileiros em arquivos `.zip` grandes (`40–95 MB` por mês), com CSVs em `iso-8859-1`, separador `;` e mudanças de nomes de colunas ao longo do tempo (Resolução CVM 175).

Este projeto automatiza todo o ciclo — da coleta até o painel analítico — garantindo reexecuções seguras (sem duplicar dados) e monitoramento das execuções.

---

## 2. Arquitetura

```mermaid
flowchart LR
    subgraph ORQ["Orquestração e Monitoramento"]
        direction LR
        AF["Apache Airflow<br/>Orquestração da DAG"] --> GRAF["Grafana<br/>Monitoramento"]
    end

    subgraph DADOS["Fluxo de Dados (CVM — Bloco 4)"]
        direction LR
        CVM["Portal CVM<br/>ZIP / CSV"] --> B["MinIO Bronze<br/>CSV Bruto"]
        B --> K["Apache Kafka<br/>Mensagens JSON"]
        K --> S["PySpark<br/>Limpeza e 3 Golds"]
        S --> D["MinIO Silver & Gold<br/>Delta Lake"]
        D --> M["MongoDB<br/>Coleções Gold"]
        M --> ST["Streamlit<br/>Dashboard Analítico"]
    end

    ORQ -. controla e valida .-> DADOS
```

---

## 3. Tecnologias e Justificativas

| Serviço | Porta (`mybridge`) | Função e Justificativa |
| :--- | :--- | :--- |
| **MinIO + Delta Lake** | `:9000` (API) / `:9001` (Web) | Data Lake S3 organizado em `cvm-bronze`, `cvm-silver` e `cvm-gold`. O Delta Lake garante transações ACID, `MERGE` (atualizações sem duplicar) e versionamento. |
| **Apache Kafka** | `:9092`, `:9093` / `:8083` (UI) | Recebe os registros em JSON desacoplando a extração do processamento, particionados pelo CNPJ do fundo. |
| **Apache Spark (PySpark)** | `:8889` (Jupyter) / DAG | Faz a limpeza, padronização de colunas da CVM, conversão de datas/valores e geração da *Silver* e das 3 tabelas *Gold*. |
| **MongoDB + Mongo Express** | `:27017` / `:8081` (Web) | Armazena as 3 coleções *Gold* com índices prontos para consultas rápidas pelo produto analítico. |
| **Apache Airflow** | `:8080` | Orquestra as 6 etapas em ordem via `PythonOperator`, com retentativas, parâmetros de execução e validação final. |
| **Grafana** | `:3000` | Conecta direto ao banco do Airflow para exibir taxa de sucesso, duração por etapa e histórico de execuções. |
| **Streamlit** | `:8501` | Produto analítico final consumindo as coleções *Gold* no MongoDB (ativos, fluxo mensal, risco/concentração de fundos e alocação de mercado). |

---

## 4. Camada Gold (3 Tabelas Analíticas)

Todas gravadas em **Delta Lake** (`cvm-gold/cda/`) com `MERGE` ACID e sincronizadas no **MongoDB** (`cvm.*`):

1. **`gold_ranking_ativos`**: visão por ativo (`VALE3`, `PETR4`, `ITUB4`...) — volume alocado, nº de fundos, ticket médio por fundo, fluxo líquido mensal (*compras − vendas*) e volume em empréstimo (BTC).
2. **`gold_carteira_fundos`**: raio-X por fundo — tamanho da carteira, diversificação, alocação `% Ações / % Debêntures / % Derivativos`, concentração na maior posição (*Top-1*) e exposição a **emissor ligado** (governança CVM).
3. **`gold_alocacao_mercado`**: visão macro por classe de aplicação, tipo de ativo e tipo de negociação com participação de mercado (`share_mercado_pct`).

### Recorte Analítico — Gestoras Independentes (Cadastro CVM)

Para separar o comportamento de **gestoras independentes de mercado** (como Legacy, SPX, Gávea, Perfin, Artesanal, Dynamo, Atmos, Kinea, Kapitalo e Ibiuna) do ruído de varejo bancário e fundos fechados, o pipeline enriquece o `BLC_4` com o Cadastro CVM (`registro_fundo_classe.zip`, Resolução 175) e aplica por padrão no painel:

- **Classes**: **Ações** e **Multimercado** (com opção de incluir Renda Fixa/Cambial).
- **Exclusões padrão**: bancos de varejo e DTVMs, fundos exclusivos (`exclusivo = S`), previdência e FMP-FGTS.
- **Por que fundos *Master* (`Profissional` / `Qualificado`) ficam incluídos**: na estrutura *Master-Feeder* brasileira, o fundo de varejo (*FIC/Feeder*, `Público Geral`) compra apenas cotas do fundo *Master* (registradas no Bloco 2); é o fundo **Master** que detém diretamente as ações, BDRs e debêntures no **Bloco 4**. Mantê-los no recorte padrão permite enxergar a carteira real das gestoras independentes.
- **Categoria de ativo**: seletor simplificado no painel (**Ações & BDRs** como padrão, além de **Debêntures**, **Derivativos** e **Todos**).

---

## 5. Estrutura das Pastas

```text
prova_pratica/
├── README.md
├── airflow/        # Dockerfile, docker-compose.yml e DAG (cvm_blc4_pipeline_dag.py)
├── minio/          # docker-compose.yml e extrator CVM -> Bronze (cvm_ingest_minio.py)
├── kafka/          # docker-compose.yml (2 brokers + UI) e producer (cvm_kafka_producer.py)
├── spark/          # Jupyter/Spark, job Kafka -> Delta Lake e notebook validacao_lakehouse_cvm.ipynb
├── mongodb/        # docker-compose.yml e carga das 3 Golds -> MongoDB (cvm_gold_to_mongo.py)
├── observability/  # docker-compose.yml e dashboard Grafana auto-provisionado
└── streamlit/      # Dockerfile, docker-compose.yml e app analítico (app.py)
```

---

## 6. Fluxo da DAG (`pipeline_cvm_blc4_medalhao`)

```text
criar_topico_kafka >> ingerir_cvm_para_minio >> publicar_csv_minio_para_kafka >> processar_spark_kafka_para_delta >> carregar_gold_para_mongodb >> validar_saida
```

1. **`criar_topico_kafka`**: garante a existência do tópico `cvm_blc_4`.
2. **`ingerir_cvm_para_minio`**: cria os buckets Medalhão, baixa o Cadastro CVM (`registro_fundo_classe.zip`) e envia os CSVs do `BLC_4` para o `cvm-bronze` (com validação estrita das competências e cache por `ETag`).
3. **`publicar_csv_minio_para_kafka`**: lê o CSV no MinIO em *streaming* e publica as linhas em JSON no Kafka.
4. **`processar_spark_kafka_para_delta`**: lê o Kafka no PySpark, faz `JOIN` com o Cadastro CVM (classe, gestora, público-alvo e flags de negócio) e grava **Silver** e as **3 tabelas Gold** em Delta Lake (com `MERGE`).
5. **`carregar_gold_para_mongodb`**: faz *upsert* idempotente das 3 tabelas *Gold* no banco `cvm` do MongoDB.
6. **`validar_saida`**: confirma a versão Delta, quantidade de registros nas camadas *Silver*/*Gold* e documentos no MongoDB.

---

## 7. Como Executar

### 7.1. Preparação
Crie a rede Docker `mybridge` e preencha os arquivos `.env` (`minio/.env`, `spark/.env` e `mongodb/.env`) com `MINIO_USER`, `MINIO_PASS`, `MONGO_USER` e `MONGO_PASS`:

```bash
docker network create mybridge
```

### 7.2. Subir os contêineres (a partir de `prova_pratica/`)
```bash
(cd minio && docker compose up -d)
(cd kafka && docker compose up -d)
(cd mongodb && docker compose up -d)
mkdir -p airflow/plugins && (cd airflow && docker compose up -d --build)
(cd observability && docker compose up -d)
(cd streamlit && docker compose up -d --build)
```

### 7.3. Disparar o pipeline
- **Airflow UI (`http://localhost:8080`, `admin`/`admin`)**: ative `pipeline_cvm_blc4_medalhao` e clique em **Trigger DAG w/ config**.
- **Via CLI**:
  ```bash
  # Ativar e disparar com amostra rápida (5.000 linhas de 202610)
  docker exec airflow-scheduler airflow dags unpause pipeline_cvm_blc4_medalhao
  docker exec airflow-scheduler airflow dags trigger pipeline_cvm_blc4_medalhao

  # Carga completa do mês (sem limite de linhas)
  docker exec airflow-scheduler airflow dags trigger pipeline_cvm_blc4_medalhao \
    --conf '{"competencias": ["202610"], "limite_linhas_por_arquivo": null}'
  ```

---

## 8. Resultados Validados

- **Airflow (`http://localhost:8080`)**: DAG `pipeline_cvm_blc4_medalhao` executada ponta a ponta para a competência `202610` completa em **~68 s** (6/6 tarefas em sucesso).
- **Silver Delta + Enriquecimento CVM (`cvm-silver/cda/blc_4_delta/`)**: **156.556 registros** tratados, com **99,8% de match** no JOIN com o Cadastro CVM (`registro_fundo_classe.zip`) e versionamento ACID validado (*Time Travel* `v0 → v4`).
- **Gold Delta + MongoDB (`cvm.*`)**: 3 coleções analíticas enriquecidas — **`gold_carteira_fundos`** (**3.435 fundos**), **`gold_ranking_ativos`** (**27.025 registros**) e **`gold_alocacao_mercado`** (**765 segmentos**), todas indexadas e idempotentes.
- **Notebook executado**: [spark/notebooks/validacao_lakehouse_cvm.ipynb](spark/notebooks/validacao_lakehouse_cvm.ipynb) comprovando consultas Delta Lake, *Time Travel* e agregações no MongoDB.
- **Grafana (`http://localhost:3000`)**: monitoramento das execuções conectado direto ao banco do Airflow.
- **Streamlit (`http://localhost:8501`)**: dashboard interativo com filtros por Classe CVM (*Ações/Multimercado*), Público-alvo, Gestora e exclusão de bancões/exclusivos/previdência.

### Volume, Otimizações e Decisões de Escala

- **Ingestão em *streaming* + cache por `ETag`**: extrai o `BLC_4` direto do `.zip` (`40–95 MB/mês`) sem carregar o arquivo inteiro em memória e evita reprocessar meses inalterados.
- **Tuning no PySpark**: `broadcast()` do Cadastro CVM (evita *shuffle* da tabela principal) + `spark.sql.shuffle.partitions=8`, fechando o mês completo (`156.556` linhas) em **~68 s**.
- **Redução de volume (Bronze → Gold)**: compressão colunar Parquet/Snappy no Delta Lake com `MERGE` ACID e pré-agregação em 3 tabelas Gold (**~80% menos registros** na camada de consumo), permitindo leitura rápida no Cosmos DB Free Tier com cache de 10 min no Streamlit.
- **Série histórica vs. Free Tier**: o pipeline já suporta carga histórica completa (`incluir_historico=True`, 2005–2026); na demonstração em nuvem foi mantida a competência mais recente (`202610`) para respeitar o teto de **1.000 RU/s** do Azure Cosmos DB Free Tier e a VM single-node (um *backfill* de 20 anos usaria compute Spark efêmero multi-nó).

---

## 9. Implantação em Nuvem (Azure + Cloudflare Zero Trust)

Além da execução local via Docker Compose, o pipeline e suas camadas de consumo e observabilidade foram publicados em nuvem com arquitetura híbrida (**Azure** + **Cloudflare Zero Trust** com autenticação One-Time PIN por e-mail):

| Serviço | URL (Cloudflare Access) | Infraestrutura em Nuvem |
| :--- | :--- | :--- |
| **Portal / Homepage** | `https://cvm.lucasmalinski.dev` | **Cloudflare Workers** (portal de links + `/readme`, `0 ms` cold start) |
| **Dashboard Streamlit** | `https://fundos.lucasmalinski.dev` | Azure Container Apps (`scale-to-zero`) + **Cosmos DB for MongoDB 7.0** (*Free Tier*) |
| **Observabilidade Grafana** | `https://grafana.lucasmalinski.dev` | Azure Container Apps (`scale-to-zero`) + **PostgreSQL Flexible Server** (`B1ms`) |
| **Apache Airflow** | `https://airflow.lucasmalinski.dev` | VM Azure (`cvm-av3-batch`, `LocalExecutor`) conectado ao PostgreSQL Azure |
| **MinIO Console** | `https://minio.lucasmalinski.dev` | Buckets Medalhão (`cvm-bronze`, `cvm-silver`, `cvm-gold`) via Cloudflare Tunnel |
| **Kafka UI** | `https://kafka.lucasmalinski.dev` | Inspeção do tópico `cvm_blc_4`, partições e mensagens JSON via Cloudflare Tunnel |
| **Mongo Express** | `https://mongo.lucasmalinski.dev` | Inspeção das 3 coleções Gold no MongoDB via Cloudflare Tunnel |

```mermaid
flowchart LR
    U["Usuário / Professor<br/>Navegador"] --> CF["Cloudflare Access<br/>OTP por E-mail + Tunnel"]
    CF --> PORTAL["Cloudflare Workers<br/>Portal (cvm.lucasmalinski.dev)"]
    CF --> ST["Azure Container Apps<br/>Streamlit (fundos.lucasmalinski.dev)"]
    CF --> GF["Azure Container Apps<br/>Grafana (grafana.lucasmalinski.dev)"]
    CF --> VM["Azure VM Batch (Cloudflare Tunnel)<br/>Airflow / MinIO / Kafka UI / Mongo Express"]
    ST --> COSMOS["Azure Cosmos DB<br/>MongoDB 7.0 (3 Coleções Gold)"]
    GF --> PG["Azure PostgreSQL<br/>Metadados Airflow"]
    VM --> PG
```

- **Segurança**: nenhuma porta de aplicação fica exposta diretamente na internet pública; o acesso exige verificação por código temporário enviado ao e-mail autorizado no Cloudflare Access, e todas as credenciais ficam fora do repositório.
