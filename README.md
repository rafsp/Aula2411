# Stream Processing Pipelines: AWS Kinesis, Snowflake e Data Pipelines

**Disciplina:** Stream Processing Pipelines  
**Professor:** Rafael S Novo Pereira  
**Instituição:** FIAP - MBA

---

## Sumário

1. [Introdução](#1-introdução)
2. [AWS Kinesis](#2-aws-kinesis)
3. [AWS Kinesis Data Analytics](#3-aws-kinesis-data-analytics)
4. [Snowflake](#4-snowflake)
5. [Comparativo: Databricks vs Snowflake](#5-comparativo-databricks-vs-snowflake)
6. [Data Pipelines](#6-data-pipelines)
7. [Laboratório 01: Snowflake Data Warehouse](#7-laboratório-01-snowflake-data-warehouse)
8. [Laboratório 02: Visualização com Looker Studio](#8-laboratório-02-visualização-com-looker-studio)
9. [Laboratório 03: Produtor de Dados com AWS Kinesis](#9-laboratório-03-produtor-de-dados-com-aws-kinesis)
10. [Scripts e Recursos](#10-scripts-e-recursos)
11. [Desafios para os Alunos](#11-desafios-para-os-alunos)

---

## 1. Introdução

Nesta aula, vamos explorar as principais tecnologias de processamento de dados em tempo real e batch, entendendo quando usar cada abordagem e como elas se integram em arquiteturas modernas de dados.

### Objetivos de Aprendizagem

Ao final desta aula, você será capaz de:

- Entender a diferença entre processamento batch e streaming
- Configurar e utilizar o Snowflake como Data Warehouse
- Criar pipelines de dados com AWS Kinesis
- Conectar fontes de dados a ferramentas de visualização
- Tomar decisões arquiteturais fundamentadas para projetos de dados

### Cenário de Negócio

Você é o **Gerente de Dados da Drogasil**, uma das maiores redes de farmácias do Brasil com mais de 1.800 lojas. Sua equipe precisa implementar duas soluções de dados:

| Projeto | Requisito | Tecnologia |
|---------|-----------|------------|
| Relatório Diário de Vendas | Consolidar vendas de todas as lojas até 8h da manhã | Snowflake (Batch) |
| Detecção de Fraude | Bloquear vendas suspeitas de medicamentos controlados em segundos | Databricks/Kinesis (Streaming) |

---

## 2. AWS Kinesis

O **Amazon Kinesis** é um serviço AWS gerenciado para capturar, armazenar e analisar grandes volumes de dados em tempo real. Ele lida com eventos contínuos como cliques, logs, IoT e transações financeiras. Ideal para aplicações que exigem respostas imediatas, como detecção de fraude e análises em tempo real.

### Por que o Kinesis?

**Dados Fluem o Tempo Todo**
Como rios de informações, os dados modernos não param: usuários clicam, sensores enviam, vídeos transmitem.

**Kinesis é o Canal que os Transporta**
Ele não armazena apenas — ele mantém os dados em movimento para processamento imediato.

### Componentes do Kinesis

| Serviço | Função |
|---------|--------|
| **Kinesis Data Streams** | Captura e armazena streams de dados |
| **Kinesis Data Firehose** | Carrega dados automaticamente em destinos como S3, Redshift |
| **Kinesis Data Analytics** | Processa e analisa streams em tempo real |
| **Kinesis Video Streams** | Captura e processa streams de vídeo |

---

## 3. AWS Kinesis Data Analytics

O AWS Kinesis Data Analytics é o serviço de processamento de dados em real-time, ideal para analisar fluxos de dados enquanto são processados.

### Características Principais

- Trabalha em conjunto com o Data Streams e/ou Firehose
- Motor de processamento baseado em **Apache Flink** (anteriormente chamado "Managed Service for Apache Flink")
- Suporte a **SQL, Python e Scala**
- Modelo **serverless** (PaaS) - sem necessidade de gerenciar infraestrutura
- Escalabilidade automática

### Integrações

O Data Analytics se integra com diversos serviços de streaming para input de dados e consegue gerar outputs para serviços que recebem informações analíticas. Integrações com o Kinesis Data Streams e/ou AWS Lambda são comuns.

```
┌─────────────────┐     ┌─────────────────────┐     ┌─────────────────┐
│  Data Sources   │────▶│  Kinesis Data       │────▶│    Outputs      │
│  - MSK          │     │  Analytics          │     │  - Data Streams │
│  - Data Streams │     │  (Query & Analyze)  │     │  - Lambda       │
└─────────────────┘     └─────────────────────┘     │  - Dashboards   │
                                                    └─────────────────┘
```

### Aplicações

- Criação de camadas de métricas (KPIs) e indicadores de negócio
- Suporte a dashboards e self-service BIs
- Monitoramento em tempo real com Apache Zeppelin

### Precificação

> **Nota:** Infelizmente o Kinesis Data Analytics não está coberto no Free Tier nem no AWS Academy.

---

## 4. Snowflake

O **Snowflake** é um **Data Cloud** — uma plataforma completa de dados em nuvem que combina:

- ✅ Data Warehouse
- ✅ Data Lake
- ✅ Data Engineering
- ✅ Data Sharing / Data Marketplace
- ✅ Secure Data Collaboration

### Arquitetura Única

Ele não é apenas um banco: é uma plataforma de dados com arquitetura própria, totalmente separada entre:

| Camada | Função |
|--------|--------|
| **Cloud Services** | Autenticação, metadados, otimização de queries |
| **Compute (Warehouses)** | Processamento de queries (escala independente) |
| **Storage** | Armazenamento de dados (formato colunar) |

### Facilidades do Snowflake

1. **Separação total de Storage e Compute** - Escale cada camada independentemente
2. **Auto-scale e Auto-suspend** - Economia automática de recursos
3. **Zero-Copy Cloning** - Crie ambientes de QA/Testing instantaneamente
4. **Time Travel + Fail-Safe** - Recupere dados apagados acidentalmente
5. **Queries em SQL** - Familiar para analistas e desenvolvedores

### Quando Usar Snowflake?

**Ideal para Projetos Corporativos:**
- Business Intelligence padronizado
- Equipes não técnicas (analistas, BI)
- Necessidade de governança forte

**Melhor quando:**
- Prioriza simplicidade
- Deseja operação hands-off
- Usa muito SQL e dashboards

---

## 5. Comparativo: Databricks vs Snowflake

### Diferenças Fundamentais

| Critério | Snowflake | Databricks |
|----------|-----------|------------|
| **Foco Principal** | Data Warehouse / BI | Data Lake / ML / Streaming |
| **Linguagem** | SQL (Snowpark para Python) | Python, Scala, SQL, R |
| **Processamento** | Batch (micro-batch) | Streaming real + Batch |
| **Latência típica** | Segundos a minutos | Milissegundos a segundos |
| **Facilidade** | Alta | Média |
| **Machine Learning** | Limitado (integrações) | Nativo (MLflow, Spark ML) |
| **Modelo de custo** | Pay-per-query | DBU + Compute |
| **Ideal para** | Analistas SQL, BI | Eng. Dados, Cientistas |

### Custos Comparativos (24x7)

| Serviço | Configuração | Custo Mensal Aprox. | Modelo | Observações |
|---------|--------------|---------------------|--------|-------------|
| AWS Kinesis Data Streams | 1 shard ativo 24x7 | US$ 100-120/mês | Por shard/hora + PUTs | Baixo custo, ótimo para ingestão contínua |
| Snowflake | Warehouse Small (S) ligado 24x7 | US$ 2.200-2.800/mês | Créditos por hora | Ideal não usar 24x7 (usar autosuspend) |
| Databricks | Cluster mínimo (1 driver + 2 workers) | US$ 3.000-4.800/mês | DBUs + VMs | Mais caro, especialmente para clusters maiores |

### Arquiteturas

**Snowflake:**
- Camada de armazenamento separada da computação
- Sem gestão de infraestrutura
- Escala automática instantânea

**Databricks:**
- Baseado no Spark
- Processamento paralelo em clusters
- Suporte a múltiplas linguagens

---

## 6. Data Pipelines

Um **Data Pipeline** nada mais é do que uma esteira que possui os processos (ou etapas) de transformação e sanitização dos dados.

### Formatos

- **Batch:** Processamento em lotes agendados
- **Streaming:** Processamento contínuo em tempo real

### Semelhanças com CI/CD

Data Pipelines possuem semelhanças com os processos de CI/CD da área de desenvolvimento de software. Etapas importantes para uma esteira robusta:

1. **Controle de Versionamento / Rollbacks**
2. **Testes Automatizados**
3. **Continuous Integration**
4. **Repositório de Artefatos**
5. **Continuous Deployment**
6. **Security & Compliance**

### Processo de Construção

```
┌─────────────────────┐
│  Determine your     │
│  goal               │
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│  Know your data     │
│  sources            │
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│  Determine ingest,  │
│  processing &       │
│  storage strategies │
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│  Monitor data and   │
│  ensure governance  │
└─────────┬───────────┘
          │
          ▼
┌─────────────────────┐
│  Create a           │
│  consumption layer  │
└─────────────────────┘
```

### Considerações

Ainda é necessário fazer inúmeras adaptações em ferramentas de CI/CD para um suporte adequado para construção de Data Pipelines. Existem benefícios interessantes na sua implementação — tema para discussão em sala.

---

## 7. Laboratório 01: Snowflake Data Warehouse

### Objetivo

Neste laboratório, você irá experimentar na prática a diferença entre processamento batch (Snowflake) e streaming (Databricks), compreendendo quando usar cada tecnologia em cenários reais de negócio.

### Pré-requisitos

- Conta de email válida
- Navegador web atualizado
- Conexão estável com internet

### Parte 1: Criando sua Conta Snowflake Trial

O Snowflake oferece uma conta trial gratuita por 30 dias com $400 em créditos. Não é necessário cartão de crédito.

**Passo 1:** Acesse https://signup.snowflake.com/

**Passo 2:** Preencha as informações:

| Campo | O que preencher |
|-------|-----------------|
| First Name | Seu primeiro nome |
| Last Name | Seu sobrenome |
| Email | Seu email pessoal ou @fiap.com.br |
| Company | FIAP MBA |
| Country | Brazil |

**Passo 3:** Selecione edição e cloud provider:

| Configuração | Recomendação | Motivo |
|--------------|--------------|--------|
| Snowflake Edition | ENTERPRISE | Acesso a todos os recursos |
| Cloud Provider | AWS | Maior disponibilidade |
| Region | South America (São Paulo) | Menor latência no Brasil |

**Passo 4:** Ative a conta pelo email recebido

**Passo 5:** Crie seu usuário e senha (mínimo 14 caracteres, com maiúscula, minúscula, número e caractere especial)

> ⚠️ **IMPORTANTE:** Salve suas credenciais em local seguro!

### Parte 2: Preparando o Ambiente

Acesse a área de SQL clicando em **Worksheets** > **+ SQL**.

#### Script 1: Configuração Inicial

```sql
-- =====================================================
-- SCRIPT 1: CONFIGURAÇÃO INICIAL
-- MBA FIAP - Lab Snowflake
-- =====================================================

-- 1.1 Criar o Database principal
CREATE DATABASE IF NOT EXISTS DROGASIL_DW;

-- 1.2 Criar o Schema para vendas
CREATE SCHEMA IF NOT EXISTS DROGASIL_DW.VENDAS;

-- 1.3 Definir contexto de trabalho
USE DATABASE DROGASIL_DW;
USE SCHEMA VENDAS;

-- 1.4 Verificar estrutura criada
SHOW DATABASES LIKE 'DROGASIL%';
SHOW SCHEMAS IN DATABASE DROGASIL_DW;
```

### Parte 3: Criando a Tabela de Vendas

#### Script 2: Estrutura da Tabela

```sql
-- =====================================================
-- SCRIPT 2: CRIAÇÃO DA TABELA DE VENDAS
-- =====================================================

-- 2.1 Criar tabela de vendas
CREATE OR REPLACE TABLE TB_VENDAS (
    venda_id        INTEGER AUTOINCREMENT PRIMARY KEY,
    loja_id         VARCHAR(10) NOT NULL,
    data_venda      TIMESTAMP NOT NULL,
    produto         VARCHAR(100) NOT NULL,
    categoria       VARCHAR(50),
    quantidade      INTEGER NOT NULL,
    valor_unitario  DECIMAL(10,2) NOT NULL,
    valor_total     DECIMAL(10,2) NOT NULL,
    forma_pagamento VARCHAR(20),
    cpf_cliente     VARCHAR(14),
    data_carga      TIMESTAMP DEFAULT CURRENT_TIMESTAMP()
);

-- 2.2 Verificar tabela criada
DESCRIBE TABLE TB_VENDAS;

-- 2.3 Criar Stage para upload de arquivos
CREATE OR REPLACE STAGE STG_VENDAS
    FILE_FORMAT = (TYPE = 'CSV' 
                   FIELD_DELIMITER = ','
                   SKIP_HEADER = 1
                   NULL_IF = ('NULL', 'null', ''));
```

### Parte 4: Carregando Dados

#### Script 3: Inserção de Dados de Exemplo

```sql
-- =====================================================
-- SCRIPT 3: INSERÇÃO DE DADOS DE EXEMPLO
-- Simulando vendas de 5 lojas Drogasil
-- =====================================================

INSERT INTO TB_VENDAS (loja_id, data_venda, produto, categoria, 
                       quantidade, valor_unitario, valor_total, 
                       forma_pagamento, cpf_cliente)
VALUES
-- Loja 001 - Shopping Morumbi
('001', '2025-01-15 08:30:00', 'Dipirona 500mg', 'Analgésicos', 
 2, 8.90, 17.80, 'PIX', '123.456.789-00'),
('001', '2025-01-15 09:15:00', 'Vitamina C 1g', 'Vitaminas', 
 1, 25.90, 25.90, 'Débito', '234.567.890-11'),
('001', '2025-01-15 10:00:00', 'Rivotril 2mg', 'Controlados', 
 3, 45.00, 135.00, 'Crédito', '345.678.901-22'),

-- Loja 002 - Av. Paulista  
('002', '2025-01-15 08:45:00', 'Protetor Solar FPS50', 'Dermocosméticos',
 1, 89.90, 89.90, 'Crédito', '456.789.012-33'),
('002', '2025-01-15 11:30:00', 'Omeprazol 20mg', 'Gastrointestinal',
 2, 32.50, 65.00, 'PIX', '567.890.123-44'),

-- Loja 003 - Shopping Eldorado
('003', '2025-01-15 14:20:00', 'Rivotril 2mg', 'Controlados',
 5, 45.00, 225.00, 'Dinheiro', '678.901.234-55'),
('003', '2025-01-15 15:00:00', 'Antibiótico Amoxicilina', 'Antibióticos',
 1, 42.00, 42.00, 'Débito', '789.012.345-66'),

-- Loja 004 - Shopping Ibirapuera
('004', '2025-01-15 16:30:00', 'Fraldas Pampers G', 'Infantil',
 2, 75.00, 150.00, 'Crédito', '890.123.456-77'),
('004', '2025-01-15 17:00:00', 'Rivotril 2mg', 'Controlados',
 4, 45.00, 180.00, 'PIX', '901.234.567-88'),

-- Loja 005 - Shopping Villa Lobos
('005', '2025-01-15 18:00:00', 'Shampoo Anticaspa', 'Higiene',
 1, 35.00, 35.00, 'Débito', '012.345.678-99'),
('005', '2025-01-15 19:30:00', 'Rivotril 2mg', 'Controlados',
 6, 45.00, 270.00, 'Crédito', '111.222.333-44');

-- Verificar dados inseridos
SELECT COUNT(*) as total_vendas FROM TB_VENDAS;
SELECT * FROM TB_VENDAS LIMIT 5;
```

### Parte 5: Análises SQL

#### 5.1 Vendas por Forma de Pagamento

```sql
SELECT 
    forma_pagamento,
    COUNT(*) AS qtd_transacoes,
    SUM(valor_total) AS faturamento,
    ROUND(AVG(valor_total), 2) AS ticket_medio
FROM TB_VENDAS
GROUP BY forma_pagamento
ORDER BY faturamento DESC;
```

#### 5.2 Ranking de Lojas por Faturamento

```sql
SELECT 
    loja_id,
    COUNT(*) AS qtd_vendas,
    SUM(valor_total) AS faturamento_total,
    ROUND(SUM(valor_total) / COUNT(*), 2) AS ticket_medio
FROM TB_VENDAS
GROUP BY loja_id
ORDER BY faturamento_total DESC;
```

#### 5.3 Produtos Mais Vendidos

```sql
SELECT 
    produto,
    categoria,
    SUM(quantidade) AS qtd_vendida,
    SUM(valor_total) AS faturamento
FROM TB_VENDAS
GROUP BY produto, categoria
ORDER BY qtd_vendida DESC
LIMIT 10;
```

#### 5.4 Alerta de Fraude: Vendas Suspeitas de Rivotril

**Regra de negócio:** Mais de 3 caixas por CPF no mesmo dia = SUSPEITO

```sql
SELECT 
    cpf_cliente,
    DATE(data_venda) AS data,
    SUM(quantidade) AS total_caixas,
    SUM(valor_total) AS valor_total,
    CASE 
        WHEN SUM(quantidade) > 3 THEN 'SUSPEITO'
        ELSE 'OK'
    END AS status_fraude
FROM TB_VENDAS
WHERE produto LIKE '%Rivotril%'
GROUP BY cpf_cliente, DATE(data_venda)
HAVING SUM(quantidade) > 3
ORDER BY total_caixas DESC;
```

#### 5.5 Vendas por Hora do Dia

```sql
SELECT 
    HOUR(data_venda) AS hora,
    COUNT(*) AS qtd_vendas,
    SUM(valor_total) AS faturamento
FROM TB_VENDAS
GROUP BY HOUR(data_venda)
ORDER BY hora;
```

### Ponto de Reflexão

> 💡 Observe a query 5.4 que identifica vendas suspeitas de medicamentos controlados. No Snowflake, essa análise roda em **batch** (após os dados serem carregados). No Databricks com Streaming, essa mesma regra poderia **bloquear a venda em tempo real**, antes de ser finalizada.

| Abordagem | Comportamento |
|-----------|--------------|
| **Snowflake (Batch)** | Detecta a fraude **após** o fato (análise post-mortem) |
| **Databricks (Streaming)** | **Previne** a fraude antes que aconteça |

---

## 8. Laboratório 02: Visualização com Looker Studio

### Objetivo

Conectar o Snowflake ao Looker Studio para criar um dashboard interativo de vendas da Drogasil. Isso demonstra o ciclo completo:

```
Dados (CSV) → Snowflake (Data Warehouse) → Looker Studio (Visualização)
```

### Pré-requisitos

- Partes 1 a 5 do Lab 01 concluídas (tabela TB_VENDAS criada e populada)
- Conta Google (Gmail)

### Parte 1: Criar Usuário no Snowflake para o Looker

Execute no Snowflake:

```sql
-- Executar como ACCOUNTADMIN
USE ROLE ACCOUNTADMIN;

-- Criar usuário para Looker (sem MFA)
CREATE USER LOOKER_USER
    PASSWORD = 'SenhaForte123!'
    DEFAULT_WAREHOUSE = 'COMPUTE_WH'
    DEFAULT_ROLE = 'PUBLIC'
    MUST_CHANGE_PASSWORD = FALSE;

-- Dar permissões
GRANT ROLE SYSADMIN TO USER LOOKER_USER;
GRANT USAGE ON WAREHOUSE COMPUTE_WH TO ROLE PUBLIC;
GRANT USAGE ON DATABASE DROGASIL_DW TO ROLE PUBLIC;
GRANT USAGE ON SCHEMA DROGASIL_DW.VENDAS TO ROLE PUBLIC;
GRANT SELECT ON ALL TABLES IN SCHEMA DROGASIL_DW.VENDAS TO ROLE PUBLIC;
```

### Parte 2: Acessando o Looker Studio

1. Acesse https://lookerstudio.google.com
2. Faça login com sua conta Google
3. Clique em **Criar** > **Fonte de dados**
4. Procure por **Snowflake** nos conectores

### Parte 3: Configurando a Conexão

Preencha os campos:

| Campo | O que preencher |
|-------|-----------------|
| Username | LOOKER_USER |
| Password | SenhaForte123! |
| Account URL | Sua URL (ex: abc12345.us-east-1.snowflakecomputing.com) |
| Role | SYSADMIN |
| Warehouse | COMPUTE_WH |
| Database | DROGASIL_DW |
| Schema | VENDAS |

### Parte 4: Query SQL para o Looker

```sql
SELECT 
    loja_id,
    data_venda,
    produto,
    categoria,
    quantidade,
    valor_unitario,
    valor_total,
    forma_pagamento,
    cpf_cliente
FROM TB_VENDAS
```

### Parte 5: Criando o Dashboard

#### Visualização 1: Faturamento por Forma de Pagamento

- **Tipo:** Gráfico de Pizza
- **Dimensão:** forma_pagamento
- **Métrica:** valor_total (SUM)

#### Visualização 2: Faturamento por Loja

- **Tipo:** Gráfico de Barras
- **Dimensão:** loja_id
- **Métrica:** valor_total (SUM)
- **Ordenar:** valor_total (Decrescente)

#### Visualização 3: Tabela de Produtos

- **Tipo:** Tabela
- **Dimensões:** produto, categoria
- **Métricas:** quantidade (SUM), valor_total (SUM)

### Troubleshooting

| Problema | Solução |
|----------|---------|
| Erro de conexão | Verifique se o warehouse está ativo no Snowflake |
| Query retorna zero registros | Confirme que executou o Script 3 |
| Campos com tipo incorreto | Altere manualmente na tela de campos |
| Gráfico não exibe dados | Verifique se a métrica está como SUM |

---

## 9. Laboratório 03: Produtor de Dados com AWS Kinesis

### Objetivo

Simular um produtor de eventos para o AWS Kinesis Data Streams, representando pedidos de delivery (estilo iFood).

### Pré-requisitos

- Conta AWS com acesso ao Kinesis
- Python 3.x instalado
- Biblioteca boto3 instalada (`pip install boto3`)

### Código do Produtor

```python
import boto3
import json
import random
import time
from datetime import datetime

print("=" * 60)
print("PRODUTOR DE DADOS - SIMULADOR DE PEDIDOS")
print("=" * 60)

kinesis = boto3.client('kinesis', region_name='sa-east-1')
STREAM_NAME = 'pedidos-ifood-stream'

RESTAURANTES = [
    "Outback - Paulista",
    "Madero - Eldorado",
    "China in Box - Moema",
    "Spoleto - Faria Lima",
    "Braz Pizzaria - Jardins",
    "Gendai - Brooklin"
]

BAIRROS = [
    "Vila Madalena",
    "Pinheiros",
    "Itaim Bibi",
    "Jardins",
    "Moema",
    "Brooklin"
]

STATUS_LISTA = ["confirmado", "preparando", "saiu_entrega", "cancelado"]
STATUS_PESOS = [40, 30, 20, 10]

def escolher_status():
    return random.choices(STATUS_LISTA, weights=STATUS_PESOS, k=1)[0]

def gerar_pedido():
    pedido = {
        "pedido_id": f"PED{random.randint(100000, 999999)}",
        "timestamp": datetime.now().isoformat(),
        "restaurante": random.choice(RESTAURANTES),
        "bairro": random.choice(BAIRROS),
        "valor": round(random.uniform(25.0, 150.0), 2),
        "status": escolher_status()
    }
    return pedido

def enviar_pedido(pedido):
    try:
        kinesis.put_record(
            StreamName=STREAM_NAME,
            Data=json.dumps(pedido),
            PartitionKey=pedido["pedido_id"]
        )
        return True
    except Exception as e:
        print(f"Erro: {e}")
        return False

print(f"Stream: {STREAM_NAME}")
print("Gerando pedidos... (Ctrl+C para parar)")
print("-" * 60)

contador = 0
valor_total = 0.0

try:
    while contador < 50:
        pedido = gerar_pedido()
        
        if enviar_pedido(pedido):
            contador += 1
            valor_total += pedido["valor"]
            
            marca = "[OK]" if pedido["status"] != "cancelado" else "[XX]"
            
            print(f"{marca} #{contador:02d} | {pedido['pedido_id']} | "
                  f"{pedido['status']:12s} | R$ {pedido['valor']:6.2f} | "
                  f"{pedido['restaurante']}")
        
        time.sleep(1)
    
    print("-" * 60)
    print(f"Finalizado: {contador} pedidos enviados")
    print(f"Valor total: R$ {valor_total:.2f}")

except KeyboardInterrupt:
    print(f"\nParado: {contador} pedidos enviados")
```

### Como Executar

1. Configure suas credenciais AWS:
   ```bash
   aws configure
   ```

2. Crie o stream no Kinesis:
   ```bash
   aws kinesis create-stream --stream-name pedidos-ifood-stream --shard-count 1
   ```

3. Execute o produtor:
   ```bash
   python produtor.py
   ```

---

## 10. Scripts e Recursos

### Script Completo para Carga via Stage

```sql
USE DATABASE DROGASIL_DW;
USE SCHEMA VENDAS;

-- Limpar tabela
TRUNCATE TABLE TB_VENDAS;

-- Configurar contexto
USE ROLE SYSADMIN;

-- Criar a STAGE
CREATE OR REPLACE STAGE STAGE_VENDAS
    COMMENT = 'Stage para arquivos de vendas';

-- Criar FILE FORMAT
CREATE OR REPLACE FILE FORMAT CSV_FORMAT
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    NULL_IF = ('NULL', 'null', '');

-- Verificar arquivos na STAGE (após upload)
LIST @STAGE_VENDAS;

-- Preview dos dados
SELECT $1, $2, $3, $4, $5 
FROM @STAGE_VENDAS/vendas_drogasil.csv
(FILE_FORMAT => 'CSV_FORMAT')
LIMIT 5;

-- Carregar dados
COPY INTO TB_VENDAS (
    loja_id,
    data_venda,
    produto,
    categoria,
    quantidade,
    valor_unitario,
    valor_total,
    forma_pagamento,
    cpf_cliente
)
FROM @STAGE_VENDAS/vendas_drogasil.csv
FILE_FORMAT = (
    TYPE = 'CSV'
    FIELD_DELIMITER = ','
    SKIP_HEADER = 1
    FIELD_OPTIONALLY_ENCLOSED_BY = '"'
)
ON_ERROR = 'CONTINUE';

-- Verificar carga
SELECT COUNT(*) AS total_registros FROM TB_VENDAS;

SELECT 
    DATE(data_venda) AS dia,
    COUNT(*) AS qtd_vendas,
    SUM(valor_total) AS faturamento
FROM TB_VENDAS
GROUP BY DATE(data_venda)
ORDER BY dia;
```

### Script para Automação com Tasks e Streams

```sql
-- Criar Stream para capturar novos registros
CREATE OR REPLACE STREAM STREAM_VENDAS_NOVOS
ON TABLE TB_VENDAS
SHOW_INITIAL_ROWS = FALSE;

-- Tabela de log do pipeline
CREATE OR REPLACE TABLE TB_PIPELINE_LOG (
    id NUMBER AUTOINCREMENT,
    data_execucao TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    registros_processados NUMBER,
    status VARCHAR(50),
    mensagem VARCHAR(500)
);

-- Task para ingestão automática
CREATE OR REPLACE TASK TASK_INGESTAO_VENDAS
    WAREHOUSE = COMPUTE_WH
    SCHEDULE = '5 MINUTE'
    COMMENT = 'Task para ingestão automática de arquivos de vendas'
AS
    COPY INTO TB_VENDAS (
        loja_id,
        data_venda,
        produto,
        categoria,
        quantidade,
        valor_unitario,
        valor_total,
        forma_pagamento,
        cpf_cliente
    )
    FROM @STAGE_VENDAS
    FILE_FORMAT = (
        TYPE = 'CSV'
        FIELD_DELIMITER = ','
        SKIP_HEADER = 1
    )
    ON_ERROR = 'CONTINUE';

-- Ativar a task
ALTER TASK TASK_INGESTAO_VENDAS RESUME;

-- Verificar tasks
SHOW TASKS;

-- Ver histórico de execução
SELECT 
    name,
    state,
    scheduled_time,
    completed_time,
    error_message
FROM TABLE(INFORMATION_SCHEMA.TASK_HISTORY(
    TASK_NAME => 'TASK_INGESTAO_VENDAS',
    SCHEDULED_TIME_RANGE_START => DATEADD(hour, -1, CURRENT_TIMESTAMP())
))
ORDER BY scheduled_time DESC;

-- Executar manualmente
EXECUTE TASK TASK_INGESTAO_VENDAS;

-- Suspender task
ALTER TASK TASK_INGESTAO_VENDAS SUSPEND;

-- Limpar stage
REMOVE @STAGE_VENDAS PATTERN = '.*';
```

---



---

## Referências e Links Úteis

- [Documentação Snowflake](https://docs.snowflake.com/)
- [AWS Kinesis Developer Guide](https://docs.aws.amazon.com/kinesis/)
- [Looker Studio Help](https://support.google.com/looker-studio)
- [Apache Flink Documentation](https://flink.apache.org/docs/)

---

## Contato

**Professor:** Rafael S Novo Pereira  
**Email:** profrafael.pereira@fiap.com.br

---

*Copyright © 2023-2025 - Prof. Rafael S Novo Pereira*  
*Todos os direitos reservados. Reprodução ou divulgação total ou parcial deste documento é expressamente proibido sem o consentimento formal, por escrito, do Professor (autor).*